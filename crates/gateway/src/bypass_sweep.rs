//! Manual emergency bypass sweep ("аварийный перебор").
//!
//! The sweep draws fresh pool egresses (per-slot redraws), then probes every
//! catalog identity on the same lane with an ABA recipe `base -> variant ->
//! base`. A variant pass is crowned `unlocked` only when both baselines on
//! that lane refused; a baseline 200 is `drift`. Probes never acquire, mark,
//! park or release a lane: they ride the lane's proxy as an opaque CONNECT
//! front so a diagnostic run cannot poison the live book.
//!
//! Only one sweep runs at a time. The state is a deep-cloned snapshot safe to
//! marshal while the background job mutates it.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use rr_common::LaneState;
use rr_gate::GateClient;
use rr_store::clock::now_rfc3339;

use crate::bypass::{
    classify_aba, feature_enabled, probe_model_body, BypassActive, BypassKit, BypassStore,
    BypassTemplate, BypassVariant, DEFAULT_BYPASS_MODEL,
};
use crate::router::{endpoint_url, ipv6_group64, Router};

/// How long a fresh redraw may take to come back on a new public address.
const FRESH_WAIT: Duration = Duration::from_secs(30);
/// Poll interval while waiting for the redrawn address.
const FRESH_POLL: Duration = Duration::from_millis(250);
/// The Go sweep pauses between lane probes to keep the quota cost sane.
const PROBE_GAP: Duration = Duration::from_millis(250);
/// One probe's total budget (execute + response head).
const PROBE_TIMEOUT: Duration = Duration::from_secs(20);
/// Read at most this much of a probe's response for the evidence line.
const PROBE_PEEK: usize = 2048;
const PROBE_READ_TIMEOUT: Duration = Duration::from_secs(3);

static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Controls one manual sweep.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassOptions {
    pub fresh: u32,
    pub model: String,
    pub all_params: bool,
    /// Run only the baseline variant: the minimal live check that a lane
    /// admits the current identity without spending the whole matrix.
    pub base_only: bool,
    /// Probe the lanes already in the pool view instead of drawing fresh
    /// egresses; those carry the live pins, so the probe proves it can reuse
    /// a warm identity rather than mint one.
    pub current_only: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassLane {
    pub proxy: String,
    pub ip: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassLaneResult {
    pub proxy: String,
    pub ip: String,
    pub status: u16,
    pub base_before: u16,
    pub base_after: u16,
    pub verdict: String,
    pub ms: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub err: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub body: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassRow {
    pub variant: String,
    pub label: String,
    pub axis: String,
    pub pass: u32,
    pub fail: u32,
    pub unlocked: u32,
    pub drift: u32,
    pub uncertain: u32,
    pub results: Vec<BypassLaneResult>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BypassSweepState {
    pub running: bool,
    pub phase: String,
    pub started_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    pub fresh: u32,
    /// Model the run was started with; the panel seeds its form from it.
    pub model: String,
    pub all_params: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub template: Option<BypassTemplate>,
    pub lanes: Vec<BypassLane>,
    pub rows: Vec<BypassRow>,
    pub active: BypassActive,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl BypassSweepState {
    fn deep_clone(&self) -> Self {
        Self {
            running: self.running,
            phase: self.phase.clone(),
            started_at: self.started_at.clone(),
            finished_at: self.finished_at.clone(),
            fresh: self.fresh,
            model: self.model.clone(),
            all_params: self.all_params,
            template: self.template.clone(),
            lanes: self.lanes.clone(),
            rows: self.rows.clone(),
            active: self.active.clone(),
            error: self.error.clone(),
        }
    }
}

/// Runtime slot for one sweep per router: the running latch and the state.
#[derive(Default)]
pub struct BypassRuntime {
    running: AtomicBool,
    state: Mutex<Option<BypassSweepState>>,
}

impl BypassRuntime {
    fn snapshot(&self) -> Option<BypassSweepState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(BypassSweepState::deep_clone)
    }

    fn set(&self, state: BypassSweepState) {
        *self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(state);
    }

    fn update(&self, change: impl FnOnce(&mut BypassSweepState)) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(state) = guard.as_mut() {
            change(state);
        }
    }
}

/// Releases the one-run latch even if the sweep task panics: a permanently
/// stuck `running=true` would hide the manual button until a restart.
struct SweepLatch(Arc<Router>);

impl Drop for SweepLatch {
    fn drop(&mut self) {
        if self.0.bypass_runtime.running.load(Ordering::SeqCst) {
            self.0
                .bypass_finish(Some("bypass sweep task terminated unexpectedly".into()));
        }
    }
}

struct ProbeTarget {
    host: String,
    port: u16,
    path: String,
}

/// One probe's identity: the model, the UA version and the tool-schema kit.
/// Grouped so the probe call stays within clippy's argument budget.
struct ProbeSpec<'a> {
    model: &'a str,
    ua: &'a str,
    kit: &'a BypassKit,
}

impl Router {
    /// Persisted identity override store (panel and live gate path share it).
    pub fn bypass_store(&self) -> &BypassStore {
        &self.bypass
    }

    pub fn bypass_active(&self) -> BypassActive {
        self.bypass.active()
    }

    pub fn bypass_apply(&self, id: &str) -> Result<BypassActive, String> {
        self.bypass.apply(id)
    }

    pub fn bypass_reset(&self) -> Result<BypassActive, String> {
        self.bypass.reset()
    }

    pub fn bypass_catalog(&self) -> Vec<BypassVariant> {
        self.bypass.catalog()
    }

    pub fn bypass_template(&self) -> Option<BypassTemplate> {
        self.bypass.template_info()
    }

    /// Current sweep state. Before the first run this is an idle state that
    /// still reports the active identity.
    pub fn bypass_state(&self) -> BypassSweepState {
        self.bypass_runtime
            .snapshot()
            .unwrap_or_else(|| BypassSweepState {
                active: self.bypass.active(),
                ..BypassSweepState::default()
            })
    }

    /// Validate one sweep and start it in the background. Only one sweep runs
    /// at a time; the returned state is the running state right after start.
    pub fn bypass_start(
        self: &Arc<Self>,
        options: BypassOptions,
    ) -> Result<BypassSweepState, String> {
        if !feature_enabled() {
            return Err(
                "bypass run is disabled by RR_BYPASS_DISABLE (or legacy RR_BYPASS_RUN=0)".into(),
            );
        }
        let options = clamp_options(options);
        let provider = self.probe_provider(&options.model)?;
        // Build (or fetch) the gate client before claiming the slot so an
        // unusable provider fails synchronously instead of as a dead job.
        self.gate_client(&provider)?;
        let template = self.bypass.template();
        let active = self.bypass.active();
        let kit = self.bypass.kit();
        if self
            .bypass_runtime
            .running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("a bypass sweep is already running".into());
        }
        let handle = match tokio::runtime::Handle::try_current() {
            Ok(handle) => handle,
            Err(_) => {
                self.bypass_runtime.running.store(false, Ordering::SeqCst);
                return Err("bypass sweep needs an async runtime".into());
            }
        };
        self.bypass_runtime.set(BypassSweepState {
            running: true,
            phase: "starting".into(),
            started_at: now_rfc3339(),
            fresh: options.fresh,
            model: options.model.clone(),
            all_params: options.all_params,
            template: template.as_ref().map(|template| template.info(&kit)),
            lanes: Vec::new(),
            rows: Vec::new(),
            active,
            ..BypassSweepState::default()
        });
        let router = self.clone();
        handle.spawn(async move {
            let _latch = SweepLatch(router.clone());
            router.run_bypass_job(options).await;
        });
        Ok(self.bypass_state())
    }

    /// Wait for the current sweep to finish (test/CLI convenience; the panel
    /// polls [`Self::bypass_state`]).
    pub async fn bypass_wait(&self) -> BypassSweepState {
        for _ in 0..1200 {
            let state = self.bypass_state();
            if !state.running {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        self.bypass_state()
    }

    fn bypass_phase(&self, phase: &str) {
        self.bypass_runtime.update(|state| {
            state.phase = phase.to_string();
        });
    }

    fn bypass_lanes(&self, lanes: &[BypassLane]) {
        self.bypass_runtime.update(|state| {
            state.lanes = lanes.to_vec();
        });
    }

    fn bypass_put_row(&self, index: usize, row: BypassRow) {
        self.bypass_runtime.update(|state| {
            if index < state.rows.len() {
                state.rows[index] = row;
            } else {
                state.rows.push(row);
            }
        });
    }

    fn bypass_finish(&self, error: Option<String>) {
        self.bypass_runtime.update(|state| {
            state.running = false;
            state.finished_at = Some(now_rfc3339());
            match &error {
                Some(message) => {
                    state.error = Some(message.clone());
                    state.phase = "error".into();
                }
                None => state.phase = "done".into(),
            }
        });
        self.bypass_runtime.running.store(false, Ordering::SeqCst);
    }

    async fn run_bypass_job(self: Arc<Self>, options: BypassOptions) {
        let result = self.run_bypass_inner(&options).await;
        self.bypass_finish(result.err());
    }

    async fn run_bypass_inner(&self, options: &BypassOptions) -> Result<(), String> {
        let provider = self.probe_provider(&options.model)?;
        let gate_client = self.gate_client(&provider)?;
        let mut lanes: Vec<BypassLane> = Vec::new();
        if !options.current_only && options.fresh > 0 {
            self.bypass_phase("drawing fresh egresses");
            lanes = self.draw_fresh_lanes(options.fresh).await;
        }
        if lanes.is_empty() {
            self.bypass_phase("reusing clean current lanes");
            lanes = self
                .current_probe_lanes(options.fresh.max(1), &provider)
                .await;
        }
        if lanes.is_empty() {
            return Err("no fresh or clean egress channel available".into());
        }
        self.bypass_lanes(&lanes);
        self.bypass_phase("probing variants (base -> variant -> base)");
        let template = self.bypass.template();
        let variants = self.bypass.sweep_variants(options.all_params);
        for (index, variant) in variants.into_iter().enumerate() {
            if options.base_only && variant.axis != "base" {
                continue;
            }
            let mut row = BypassRow {
                variant: variant.id.clone(),
                label: variant.label.clone(),
                axis: variant.axis.clone(),
                ..BypassRow::default()
            };
            self.bypass_put_row(index, row.clone());
            // A per-property variant only needs one lane to answer "is this
            // parameter blocked"; the full matrix over every egress would
            // multiply the token cost by the lane count.
            let probe_lanes: &[BypassLane] = if variant.id.starts_with("prop:") && lanes.len() > 1 {
                &lanes[..1]
            } else {
                &lanes
            };
            for lane in probe_lanes {
                let result = self
                    .probe_ab(
                        &options.model,
                        &variant,
                        lane,
                        template.as_deref(),
                        &provider,
                        &gate_client,
                    )
                    .await;
                if result.status == 200 {
                    row.pass += 1;
                } else {
                    row.fail += 1;
                }
                match result.verdict.as_str() {
                    "unlocked" => row.unlocked += 1,
                    "drift" => row.drift += 1,
                    "uncertain" => row.uncertain += 1,
                    _ => {}
                }
                row.results.push(result);
                self.bypass_put_row(index, row.clone());
                tokio::time::sleep(PROBE_GAP).await;
            }
        }
        Ok(())
    }

    fn probe_provider(&self, model: &str) -> Result<crate::router::ProviderConfig, String> {
        let providers = self.providers_snapshot();
        providers
            .iter()
            .find(|provider| provider.uses_gate() && provider.publishes(model))
            .or_else(|| {
                providers
                    .iter()
                    .find(|provider| provider.uses_gate() && provider.allows(model))
            })
            .cloned()
            .ok_or_else(|| format!("no gate provider serves model {model}"))
    }

    async fn draw_fresh_lanes(&self, fresh: u32) -> Vec<BypassLane> {
        let Some(pool) = self.pool() else {
            return Vec::new();
        };
        let Ok(snapshot) = pool.snapshot().await else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let mut groups = HashSet::new();
        for lane in snapshot.view.lanes {
            if out.len() >= fresh as usize {
                break;
            }
            if lane.state != LaneState::Up || lane.public_ip.trim().is_empty() {
                continue;
            }
            if !groups.insert(lane_group_key(&lane.public_ip, &lane.group64)) {
                continue;
            }
            if self.lane_busy(&lane.id) {
                // Redrawing a lane with a live stream would reset the answer.
                continue;
            }
            if !proxy_reachable(&lane.proxy).await {
                continue;
            }
            let old_ip = lane.public_ip.clone();
            if pool.redraw(Some(&lane.id)).await.is_err() {
                continue;
            }
            let deadline = Instant::now() + FRESH_WAIT;
            let mut fresh_ip = None;
            loop {
                if let Ok(snapshot) = pool.snapshot().await {
                    if let Some(found) = snapshot
                        .view
                        .lanes
                        .iter()
                        .find(|candidate| candidate.id == lane.id)
                    {
                        if !found.public_ip.trim().is_empty() && found.public_ip != old_ip {
                            fresh_ip = Some(found.public_ip.clone());
                            break;
                        }
                    }
                }
                if Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(FRESH_POLL).await;
            }
            if let Some(ip) = fresh_ip {
                out.push(BypassLane {
                    proxy: lane.proxy,
                    ip,
                });
            }
        }
        out
    }

    async fn current_probe_lanes(
        &self,
        want: u32,
        provider: &crate::router::ProviderConfig,
    ) -> Vec<BypassLane> {
        let Some(pool) = self.pool() else {
            return direct_lane(provider);
        };
        let Ok(snapshot) = pool.snapshot().await else {
            return direct_lane(provider);
        };
        if snapshot.view.lanes.is_empty() {
            return direct_lane(provider);
        }
        let mut out = Vec::new();
        let mut groups = HashSet::new();
        for lane in snapshot.view.lanes {
            if out.len() >= want as usize {
                break;
            }
            if lane.state != LaneState::Up || lane.public_ip.trim().is_empty() {
                continue;
            }
            if !groups.insert(lane_group_key(&lane.public_ip, &lane.group64)) {
                continue;
            }
            if !proxy_reachable(&lane.proxy).await {
                continue;
            }
            out.push(BypassLane {
                proxy: lane.proxy,
                ip: lane.public_ip,
            });
        }
        if out.is_empty() {
            direct_lane(provider)
        } else {
            out
        }
    }

    async fn probe_ab(
        &self,
        model: &str,
        variant: &BypassVariant,
        lane: &BypassLane,
        template: Option<&crate::bypass::ProbeTemplate>,
        provider: &crate::router::ProviderConfig,
        gate_client: &Arc<GateClient>,
    ) -> BypassLaneResult {
        let active = self.bypass.active();
        let active_kit = self.bypass.kit();
        if variant.axis == "base" {
            let spec = ProbeSpec {
                model,
                ua: active.ua_or_default(),
                kit: &active_kit,
            };
            let mut result = self
                .probe_once(&spec, lane, template, provider, gate_client, "base")
                .await;
            result.verdict = "base".into();
            return result;
        }
        let before = self
            .probe_once(
                &ProbeSpec {
                    model,
                    ua: active.ua_or_default(),
                    kit: &active_kit,
                },
                lane,
                template,
                provider,
                gate_client,
                "b1",
            )
            .await;
        let mut result = BypassLaneResult {
            proxy: lane.proxy.clone(),
            ip: lane.ip.clone(),
            base_before: before.status,
            ..BypassLaneResult::default()
        };
        let mut kit = active_kit.clone();
        let mut ua = active.ua_or_default().to_string();
        if variant.axis == "kit" {
            match self.bypass.kit_for(variant) {
                Ok(resolved) => kit = resolved,
                Err(error) => {
                    result.verdict = "error".into();
                    result.err = error;
                    return result;
                }
            }
        }
        if variant.axis == "ua" {
            ua = variant.value.clone();
        }
        let mid = self
            .probe_once(
                &ProbeSpec {
                    model,
                    ua: &ua,
                    kit: &kit,
                },
                lane,
                template,
                provider,
                gate_client,
                "v",
            )
            .await;
        result.status = mid.status;
        result.ms = mid.ms;
        result.err = mid.err;
        result.body = mid.body;
        if mid.status != 200 {
            result.verdict = "blocked".into();
            return result;
        }
        if before.status == 200 {
            result.verdict = "drift".into();
            return result;
        }
        let after = self
            .probe_once(
                &ProbeSpec {
                    model,
                    ua: active.ua_or_default(),
                    kit: &active_kit,
                },
                lane,
                template,
                provider,
                gate_client,
                "b2",
            )
            .await;
        result.base_after = after.status;
        result.verdict = match classify_aba(false, before.status, mid.status, after.status) {
            "unlocked" if after.status == 200 => "drift",
            verdict => verdict,
        }
        .into();
        result
    }

    async fn probe_once(
        &self,
        spec: &ProbeSpec<'_>,
        lane: &BypassLane,
        template: Option<&crate::bypass::ProbeTemplate>,
        provider: &crate::router::ProviderConfig,
        gate_client: &Arc<GateClient>,
        phase: &str,
    ) -> BypassLaneResult {
        let mut result = BypassLaneResult {
            proxy: lane.proxy.clone(),
            ip: lane.ip.clone(),
            ..BypassLaneResult::default()
        };
        let target = match probe_target(provider) {
            Ok(target) => target,
            Err(error) => {
                result.err = error;
                return result;
            }
        };
        // `probe_model_body` translates the captured wire names back through
        // the ACTIVE kit, then into the probe kit's wire names.
        let body = probe_model_body(spec.model, spec.kit, template, &self.bypass.kit());
        let target_ms = now_ms();
        let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
        let seed = format!(
            "bypass|{}|{}|{}|{}|{seq}",
            lane.proxy,
            spec.ua,
            phase,
            std::process::id()
        );
        let session = rr_gate::mint_session(&seed, target_ms);
        let request_id = rr_gate::mint_cli_id("msg_", &seed, target_ms);
        let (wire_body, encoding) = rr_gate::encode_gate_body(&body);
        let headers = rr_gate::opencode_cli_headers(
            &target.host,
            spec.ua,
            Some(&request_id),
            Some(&session),
            wire_body.len(),
            encoding,
        );
        let shape_ok = rr_gate::gated_shape_complete(&body, true);
        let request = rr_gate::GateRequest::new(
            (!lane.proxy.trim().is_empty()).then(|| lane.proxy.clone()),
            &target.host,
            target.port,
            "POST",
            target.path,
            headers,
            wire_body,
            shape_ok,
        );
        let started = Instant::now();
        let executed = tokio::time::timeout(PROBE_TIMEOUT, gate_client.execute(request)).await;
        let response = match executed {
            Err(_) => {
                result.ms = started.elapsed().as_millis() as u64;
                result.err = format!("probe timed out after {}s", PROBE_TIMEOUT.as_secs());
                return result;
            }
            Ok(Err(error)) => {
                result.ms = started.elapsed().as_millis() as u64;
                result.err = error.to_string();
                return result;
            }
            Ok(Ok(response)) => response,
        };
        result.ms = started.elapsed().as_millis() as u64;
        result.status = response.status;
        let mut body = response.body;
        let mut preview = Vec::new();
        let _ = tokio::time::timeout(PROBE_READ_TIMEOUT, async {
            while preview.len() < PROBE_PEEK {
                match body.next_chunk(PROBE_PEEK - preview.len()).await {
                    Ok(Some(chunk)) => preview.extend_from_slice(&chunk),
                    _ => break,
                }
            }
        })
        .await;
        if !preview.is_empty() {
            let text = String::from_utf8_lossy(&preview);
            let text = text.trim();
            if !text.is_empty() {
                let mut short: String = text.chars().take(220).collect();
                if text.chars().count() > 220 {
                    short.push('…');
                }
                result.body = short;
            }
        }
        result
    }
}

fn clamp_options(mut options: BypassOptions) -> BypassOptions {
    if options.fresh == 0 {
        options.fresh = 3;
    }
    options.fresh = options.fresh.min(5);
    let model = options.model.trim();
    options.model = if model.is_empty() {
        DEFAULT_BYPASS_MODEL.to_string()
    } else {
        model.to_string()
    };
    options
}

fn direct_lane(provider: &crate::router::ProviderConfig) -> Vec<BypassLane> {
    vec![BypassLane {
        proxy: provider.proxy.clone().unwrap_or_default(),
        ip: String::new(),
    }]
}

fn probe_target(provider: &crate::router::ProviderConfig) -> Result<ProbeTarget, String> {
    let url = endpoint_url(&provider.base_url, "/chat/completions");
    let uri: http::Uri = url
        .parse()
        .map_err(|error| format!("invalid upstream url {url}: {error}"))?;
    let host = uri
        .host()
        .ok_or_else(|| format!("upstream url {url} has no host"))?
        .to_string();
    let port = uri.port_u16().unwrap_or(match uri.scheme_str() {
        Some("http") => 80,
        _ => 443,
    });
    let path = uri
        .path_and_query()
        .map(|path| path.as_str().to_string())
        .unwrap_or_else(|| "/".into());
    Ok(ProbeTarget { host, port, path })
}

fn lane_group_key(ip: &str, reported: &str) -> String {
    let reported = reported.trim();
    if !reported.is_empty() {
        return reported.to_string();
    }
    if let Some(group) = ipv6_group64(ip) {
        return group;
    }
    let parts: Vec<&str> = ip.trim().split('.').collect();
    if parts.len() == 4 {
        return format!("{}.{}.{}.0/24", parts[0], parts[1], parts[2]);
    }
    ip.trim().to_string()
}

async fn proxy_reachable(proxy: &str) -> bool {
    let proxy = proxy.trim();
    if proxy.is_empty() {
        // Direct leg: the gate client dials the upstream itself.
        return true;
    }
    let Some(endpoint) = proxy_endpoint(proxy) else {
        return false;
    };
    matches!(
        tokio::time::timeout(
            Duration::from_millis(700),
            tokio::net::TcpStream::connect(endpoint)
        )
        .await,
        Ok(Ok(_))
    )
}

fn proxy_endpoint(proxy: &str) -> Option<String> {
    let (default_port, rest) = match proxy.split_once("://") {
        Some(("https", rest)) => (443, rest),
        Some((_, rest)) => (80, rest),
        None => (80, proxy),
    };
    let authority = rest.split('/').next()?.trim();
    if authority.is_empty() {
        return None;
    }
    if let Some(stripped) = authority.strip_prefix('[') {
        let (host, after) = stripped.split_once(']')?;
        let port = after
            .strip_prefix(':')
            .and_then(|port| port.parse::<u16>().ok());
        return Some(format!("[{host}]:{}", port.unwrap_or(default_port)));
    }
    match authority.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
            Some(format!("{host}:{port}"))
        }
        _ => Some(format!("{authority}:{default_port}")),
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_clamp_and_default() {
        let options = clamp_options(BypassOptions::default());
        assert_eq!(options.fresh, 3);
        assert_eq!(options.model, DEFAULT_BYPASS_MODEL);
        assert_eq!(
            clamp_options(BypassOptions {
                fresh: 9,
                model: " m ".into(),
                ..BypassOptions::default()
            })
            .fresh,
            5
        );
        assert_eq!(
            clamp_options(BypassOptions {
                fresh: 1,
                model: "m".into(),
                ..BypassOptions::default()
            })
            .model,
            "m"
        );
    }

    #[test]
    fn group_key_uses_reported_group_then_ip_prefix() {
        assert_eq!(
            lane_group_key("1.2.3.4", "dead:beef::/64"),
            "dead:beef::/64"
        );
        assert_eq!(lane_group_key("1.2.3.4", ""), "1.2.3.0/24");
        assert_eq!(lane_group_key("2a00:1:2:3:4:5:6:7", ""), "2a00:1:2:3");
    }

    #[test]
    fn proxy_endpoint_parses_schemes_and_defaults() {
        assert_eq!(
            proxy_endpoint("http://127.0.0.1:8750").as_deref(),
            Some("127.0.0.1:8750")
        );
        assert_eq!(
            proxy_endpoint("https://proxy.local").as_deref(),
            Some("proxy.local:443")
        );
        assert_eq!(
            proxy_endpoint("socks5://[::1]:1080/path").as_deref(),
            Some("[::1]:1080")
        );
        assert_eq!(proxy_endpoint(" ").as_deref(), None);
    }
}
