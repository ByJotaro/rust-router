//! Third-party transport paths for a WARP lane.
//!
//! Cloudflare WARP picks its serving colo from the address the WireGuard
//! handshake originates from. The Go stand therefore carries a lane's UDP
//! through a Shadowsocks or SOCKS5 relay (`-paths-file`) to get a different
//! country/window. This module models those paths, parses the Go syntaxes,
//! and owns the least-used assignment policy shared by all lanes.
//!
//! Supported forms:
//! - `direct`
//! - `socks5://[user:pass@]host:port`, `socks://...`, and the bare Go form
//!   `[user:pass@]host:port` used by `pool.socks5_proxy`
//! - `ss://method:password@host:port` (the fleet's greppable form)
//! - SIP002 `ss://base64(method:password)@host:port` and the legacy
//!   `ss://base64(method:password@host:port)`; URL-safe base64 with or
//!   without padding is accepted.
//!
//! Shadowsocks plugin URLs (`?plugin=`) are rejected: the Go fleet's nodes
//! are plain AEAD UDP relays (`cmd/warp-router/ssbind.go`), and a plugin
//! would need a local plugin process this crate does not run.

use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::Engine as _;

/// AEAD ciphers the Go fleet uses for Shadowsocks UDP (`ssbind.go`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SsMethod {
    Aes128Gcm,
    Aes256Gcm,
    Chacha20IetfPoly1305,
}

impl SsMethod {
    pub fn parse(method: &str) -> Result<Self, String> {
        match method.trim().to_ascii_lowercase().as_str() {
            "aes-128-gcm" => Ok(Self::Aes128Gcm),
            "aes-256-gcm" => Ok(Self::Aes256Gcm),
            "chacha20-ietf-poly1305" => Ok(Self::Chacha20IetfPoly1305),
            other => Err(format!(
                "unsupported ss cipher {other:?} (supported: aes-128-gcm, aes-256-gcm, chacha20-ietf-poly1305)"
            )),
        }
    }

    pub fn key_len(self) -> usize {
        match self {
            Self::Aes128Gcm => 16,
            Self::Aes256Gcm | Self::Chacha20IetfPoly1305 => 32,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Aes128Gcm => "aes-128-gcm",
            Self::Aes256Gcm => "aes-256-gcm",
            Self::Chacha20IetfPoly1305 => "chacha20-ietf-poly1305",
        }
    }
}

/// SOCKS5 proxy credentials. The Go bind splits `user:pass@host:port` at the
/// first `@` and the first `:` (a password may contain further colons).
#[derive(Clone, PartialEq, Eq)]
pub struct Socks5Auth {
    pub username: String,
    pub password: String,
}

impl fmt::Debug for Socks5Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Socks5Auth")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// One SOCKS5 UDP ASSOCIATE relay.
#[derive(Clone, PartialEq, Eq)]
pub struct Socks5Path {
    pub server: String,
    pub port: u16,
    pub auth: Option<Socks5Auth>,
}

impl fmt::Debug for Socks5Path {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "socks5://{}:{}", self.server, self.port)?;
        if self.auth.is_some() {
            f.write_str(" (auth)")?;
        }
        Ok(())
    }
}

impl Socks5Path {
    /// Parse the Go forms: either a full `socks5://`/`socks://` URL or the
    /// bare `[user:pass@]host:port` string `pool.socks5_proxy` carries.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let spec = spec.trim();
        let shown = redact_path(spec);
        let rest = strip_scheme(spec, "socks5://")
            .or_else(|| strip_scheme(spec, "socks://"))
            .unwrap_or(spec);
        let rest = rest.split('#').next().unwrap_or(rest).trim_end_matches('/');
        if rest.is_empty() {
            return Err("socks5 path is empty".into());
        }
        let (userinfo, hostport) = match rest.split_once('@') {
            Some((userinfo, hostport)) => (Some(userinfo), hostport),
            None => (None, rest),
        };
        let auth = match userinfo {
            Some(userinfo) => {
                let decoded = percent_decode(userinfo)?;
                let (username, password) = match decoded.split_once(':') {
                    Some((user, pass)) => (user.to_string(), pass.to_string()),
                    None => (decoded, String::new()),
                };
                if username.len() > 255 || password.len() > 255 {
                    return Err("socks5 credentials exceed 255 bytes".into());
                }
                Some(Socks5Auth { username, password })
            }
            None => None,
        };
        let (server, port) =
            split_host_port(hostport, false).map_err(|e| format!("socks5 path {shown:?}: {e}"))?;
        Ok(Self { server, port, auth })
    }
}

/// One Shadowsocks AEAD UDP relay.
#[derive(Clone, PartialEq, Eq)]
pub struct SsPath {
    pub server: String,
    pub port: u16,
    pub method: SsMethod,
    pub password: String,
}

impl fmt::Debug for SsPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ss://{}:***@{}:{}",
            self.method.name(),
            self.server,
            self.port
        )
    }
}

impl SsPath {
    /// Parse the fleet form plus SIP002/l egacy base64 forms. Only the
    /// password is percent-decoded, matching SIP002.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let spec = spec.trim();
        let shown = redact_path(spec);
        let rest = strip_scheme(spec, "ss://")
            .ok_or_else(|| format!("ss path {shown:?}: missing ss:// scheme"))?;
        let (rest, _fragment) = match rest.split_once('#') {
            Some((body, fragment)) => (body, Some(fragment)),
            None => (rest, None),
        };
        let rest = match rest.split_once('?') {
            Some((_body, query)) => {
                if query.to_ascii_lowercase().contains("plugin") {
                    return Err(format!(
                        "ss path {shown:?}: plugin URLs are unsupported (the Go fleet uses plain AEAD UDP relays)"
                    ));
                }
                return Err(format!(
                    "ss path {shown:?}: query strings are unsupported (only plain AEAD UDP relays)"
                ));
            }
            None => rest,
        };
        let rest = rest.trim_end_matches('/');
        if rest.is_empty() {
            return Err(format!("ss path {shown:?}: empty"));
        }

        // `@` separates userinfo from the server. Base64 alphabets contain
        // no `@`, so its absence means the legacy whole-body base64 form.
        // Go's `parseSSURL` splits at the LAST `@`, so a password may
        // contain `@` (the SOCKS5 parser deliberately splits at the first).
        let (userinfo, hostport) = match rest.rsplit_once('@') {
            Some((userinfo, hostport)) => (percent_decode(userinfo)?, hostport.to_string()),
            None => {
                let decoded = decode_base64(rest)
                    .map_err(|e| format!("ss path {shown:?}: legacy base64: {e}"))?;
                let text = String::from_utf8(decoded)
                    .map_err(|_| format!("ss path {shown:?}: legacy base64 is not UTF-8"))?;
                let (userinfo, hostport) = text.split_once('@').ok_or_else(|| {
                    format!("ss path {shown:?}: base64 body needs method:password@host:port")
                })?;
                (percent_decode(userinfo)?, hostport.to_string())
            }
        };
        // SIP002 puts base64(method:password) in the userinfo; the fleet
        // form puts method:password there verbatim.
        let creds = if userinfo.contains(':') {
            userinfo
        } else {
            let decoded = decode_base64(&userinfo)
                .map_err(|e| format!("ss path {shown:?}: userinfo base64: {e}"))?;
            String::from_utf8(decoded)
                .map_err(|_| format!("ss path {shown:?}: userinfo base64 is not UTF-8"))?
        };
        let (method, password) = creds
            .split_once(':')
            .ok_or_else(|| format!("ss path {shown:?}: expected method:password"))?;
        let method = SsMethod::parse(method).map_err(|e| format!("ss path {shown:?}: {e}"))?;
        if password.is_empty() {
            return Err(format!("ss path {shown:?}: empty password"));
        }
        let (server, port) =
            split_host_port(&hostport, false).map_err(|e| format!("ss path {shown:?}: {e}"))?;
        Ok(Self {
            server,
            port,
            method,
            password: password.to_string(),
        })
    }
}

/// A hop a lane's WireGuard UDP can take to reach Cloudflare.
#[derive(Clone, PartialEq, Eq)]
pub enum TransportPath {
    Direct,
    Socks5(Socks5Path),
    Ss(SsPath),
}

impl TransportPath {
    /// Parse one `paths_file` line or `pool.paths` entry.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let spec = spec.trim();
        if spec.is_empty() {
            return Err("empty transport path".into());
        }
        if spec.eq_ignore_ascii_case("direct") {
            return Ok(Self::Direct);
        }
        let lower = spec.to_ascii_lowercase();
        if lower.starts_with("socks5://") || lower.starts_with("socks://") {
            return Ok(Self::Socks5(Socks5Path::parse(spec)?));
        }
        if lower.starts_with("ss://") {
            return Ok(Self::Ss(SsPath::parse(spec)?));
        }
        if spec.contains("://") {
            let scheme = spec.split("://").next().unwrap_or_default();
            return Err(format!(
                "unsupported transport scheme {scheme:?} (use direct, socks5://, socks:// or ss://)"
            ));
        }
        // Go accepts a bare `[user:pass@]host:port` for pool.socks5_proxy.
        Ok(Self::Socks5(Socks5Path::parse(spec)?))
    }

    /// `true` when the datagrams leave on the host's own UDP socket.
    pub fn is_direct(&self) -> bool {
        matches!(self, Self::Direct)
    }

    /// Diagnostics label with no credential material.
    pub fn label(&self) -> String {
        match self {
            Self::Direct => "direct".to_string(),
            Self::Socks5(p) => format!("socks5://{}:{}", p.server, p.port),
            Self::Ss(p) => format!("ss:{}@{}:{}", p.method.name(), p.server, p.port),
        }
    }
}

impl fmt::Debug for TransportPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.label())
    }
}

/// Destination of a WireGuard datagram. Proxied paths keep a hostname
/// unresolved so the proxy resolves it (`ATYP=0x03`), never host DNS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EndpointTarget {
    Ip(SocketAddr),
    Host { host: String, port: u16 },
}

impl EndpointTarget {
    pub fn parse(endpoint: &str) -> Result<Self, String> {
        let endpoint = endpoint.trim();
        if endpoint.is_empty() {
            return Err("empty endpoint".into());
        }
        if let Ok(addr) = endpoint.parse::<SocketAddr>() {
            return Ok(Self::Ip(addr));
        }
        let (host, port) =
            split_host_port(endpoint, true).map_err(|e| format!("endpoint {endpoint:?}: {e}"))?;
        Ok(Self::Host { host, port })
    }

    pub fn port(&self) -> u16 {
        match self {
            Self::Ip(addr) => addr.port(),
            Self::Host { port, .. } => *port,
        }
    }

    pub fn label(&self) -> String {
        match self {
            Self::Ip(addr) => addr.to_string(),
            Self::Host { host, port } => format!("{host}:{port}"),
        }
    }
}

/// Least-used path selection and direct-fallback policy.
#[derive(Clone, Debug)]
pub struct PathPolicy {
    /// Consecutive path failures after which the lane heals on direct UDP.
    /// Go's `directAfterPathFails` is 2.
    pub direct_after_path_fails: u32,
    /// How long a path that just failed is excluded from new assignments.
    pub failure_cooldown: Duration,
}

impl Default for PathPolicy {
    fn default() -> Self {
        Self {
            direct_after_path_fails: 2,
            failure_cooldown: Duration::from_secs(60),
        }
    }
}

/// The path a lane start attempt should use. `path_id == None` is the
/// unconditional direct fallback (not an entry of the configured list).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathChoice {
    pub path_id: Option<usize>,
    pub path: TransportPath,
}

impl PathChoice {
    pub fn direct() -> Self {
        Self {
            path_id: None,
            path: TransportPath::Direct,
        }
    }

    fn at(path_id: usize, path: TransportPath) -> Self {
        Self {
            path_id: Some(path_id),
            path,
        }
    }

    pub fn is_direct(&self) -> bool {
        self.path.is_direct()
    }

    pub fn label(&self) -> String {
        self.path.label()
    }
}

#[derive(Clone, Debug, Default)]
struct LaneState {
    /// Active lease, `None` while the lane is stopped/direct.
    path_id: Option<usize>,
    /// Last path the lane used, kept across `release` so a restarted lane
    /// resumes the same colo where possible.
    last_path_id: Option<usize>,
    path_fails: u32,
}

#[derive(Debug, Default)]
struct SelectorState {
    active: Vec<usize>,
    failures: Vec<u32>,
    cooldown_until: Vec<Option<Instant>>,
    cursor: usize,
    lanes: HashMap<String, LaneState>,
}

/// Shared by every lane of a pool: assigns the least-used path, excludes
/// recently failed paths, remembers each lane's path (a heal/rotation must
/// keep it where possible) and counts consecutive failures for the
/// direct-UDP fallback.
#[derive(Debug)]
pub struct PathSelector {
    paths: Vec<TransportPath>,
    policy: PathPolicy,
    state: Mutex<SelectorState>,
}

impl PathSelector {
    pub fn new(paths: Vec<TransportPath>, policy: PathPolicy) -> Self {
        let len = paths.len();
        Self {
            paths,
            policy,
            state: Mutex::new(SelectorState {
                active: vec![0; len],
                failures: vec![0; len],
                cooldown_until: vec![None; len],
                cursor: 0,
                lanes: HashMap::new(),
            }),
        }
    }

    pub fn paths(&self) -> &[TransportPath] {
        &self.paths
    }

    pub fn policy(&self) -> &PathPolicy {
        &self.policy
    }

    /// Upper bound on start attempts when paths keep failing: enough tries
    /// for each path plus the direct fallback, never an endless loop.
    pub fn max_attempts(&self) -> usize {
        if self.paths.is_empty() {
            return 1;
        }
        self.threshold() as usize + self.paths.len() + 1
    }

    fn threshold(&self) -> u32 {
        self.policy.direct_after_path_fails.max(1)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SelectorState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Pick the path for a lane that is starting (or rotating). Reuses the
    /// lane's previous path when it is still usable; otherwise takes the
    /// least-used non-cooling path, or direct once the failure threshold is
    /// reached.
    pub fn begin(&self, lane: &str) -> (PathChoice, u32) {
        let now = Instant::now();
        let mut st = self.lock();
        let mut ls = st.lanes.get(lane).cloned().unwrap_or_default();
        if self.paths.is_empty() {
            return (PathChoice::direct(), ls.path_fails);
        }
        if ls.path_fails >= self.threshold() {
            release_active(&mut st.active, ls.path_id);
            ls.path_id = None;
            st.lanes.insert(lane.to_string(), ls.clone());
            return (PathChoice::direct(), ls.path_fails);
        }
        let preferred = ls.path_id.or(ls.last_path_id);
        if let Some(id) = preferred {
            if id < self.paths.len() && !cooling(&st, id, now) {
                if ls.path_id != Some(id) {
                    st.active[id] += 1;
                    ls.path_id = Some(id);
                    ls.last_path_id = Some(id);
                    st.lanes.insert(lane.to_string(), ls.clone());
                }
                return (PathChoice::at(id, self.paths[id].clone()), ls.path_fails);
            }
        }
        let next = pick_least_used(&mut st, now);
        release_active(&mut st.active, ls.path_id);
        ls.path_id = None;
        match next {
            Some(id) => {
                st.active[id] += 1;
                ls.path_id = Some(id);
                ls.last_path_id = Some(id);
                st.lanes.insert(lane.to_string(), ls.clone());
                (PathChoice::at(id, self.paths[id].clone()), ls.path_fails)
            }
            None => {
                st.lanes.insert(lane.to_string(), ls.clone());
                (PathChoice::direct(), ls.path_fails)
            }
        }
    }

    /// Record a failed start/rotation on `lane`; returns the next choice and
    /// the lane's consecutive-failure count. The failed path is put on
    /// cooldown so no other lane takes it immediately.
    pub fn failure(&self, lane: &str) -> (PathChoice, u32) {
        let now = Instant::now();
        let mut st = self.lock();
        let mut ls = st.lanes.get(lane).cloned().unwrap_or_default();
        ls.path_fails = ls.path_fails.saturating_add(1);
        if let Some(id) = ls.path_id {
            if id < self.paths.len() {
                st.failures[id] = st.failures[id].saturating_add(1);
                st.cooldown_until[id] = Some(now + self.policy.failure_cooldown);
            }
            release_active(&mut st.active, Some(id));
            ls.path_id = None;
            // The failed path must not be preferred again.
            ls.last_path_id = None;
        }
        if self.paths.is_empty() || ls.path_fails >= self.threshold() {
            st.lanes.insert(lane.to_string(), ls.clone());
            return (PathChoice::direct(), ls.path_fails);
        }
        match pick_least_used(&mut st, now) {
            Some(id) => {
                st.active[id] += 1;
                ls.path_id = Some(id);
                ls.last_path_id = Some(id);
                st.lanes.insert(lane.to_string(), ls.clone());
                (PathChoice::at(id, self.paths[id].clone()), ls.path_fails)
            }
            None => {
                st.lanes.insert(lane.to_string(), ls.clone());
                (PathChoice::direct(), ls.path_fails)
            }
        }
    }

    /// Record a successful start/rotation. A success on a real configured
    /// path clears the lane's failure streak; a success on the unconditional
    /// direct fallback keeps it (Go's `pathFails` never resets while direct,
    /// so a lane does not churn back into a dead path class). Returns the
    /// lane's failure count after the update.
    pub fn success(&self, lane: &str) -> u32 {
        let mut st = self.lock();
        let mut ls = st.lanes.get(lane).cloned().unwrap_or_default();
        if let Some(id) = ls.path_id {
            ls.path_fails = 0;
            if id < self.paths.len() {
                st.failures[id] = 0;
                st.cooldown_until[id] = None;
            }
        }
        let fails = ls.path_fails;
        st.lanes.insert(lane.to_string(), ls);
        fails
    }

    /// Force the next `begin` for `lane` onto the next configured path
    /// (round-robin from the path it just used). No cooldown is set: putting
    /// every old path on cooldown drains the whole list into the direct
    /// fallback, which hands back the same burned /64.
    pub fn rotate_away(&self, lane: &str) {
        let now = Instant::now();
        let mut st = self.lock();
        let mut ls = st.lanes.get(lane).cloned().unwrap_or_default();
        let used = ls.path_id.or(ls.last_path_id);
        release_active(&mut st.active, ls.path_id);
        ls.path_id = None;
        if self.paths.is_empty() {
            st.lanes.insert(lane.to_string(), ls);
            return;
        }
        let start = used.map(|id| (id + 1) % self.paths.len()).unwrap_or(0);
        let mut pick = None;
        for off in 0..self.paths.len() {
            let id = (start + off) % self.paths.len();
            if !cooling(&st, id, now) {
                pick = Some(id);
                break;
            }
        }
        ls.last_path_id = pick;
        ls.path_fails = 0;
        st.lanes.insert(lane.to_string(), ls);
    }

    /// Release the lane's active lease but keep its path/failure state so a
    /// restarted lane resumes on the same path where possible.
    pub fn release(&self, lane: &str) {
        let mut st = self.lock();
        if let Some(mut ls) = st.lanes.get(lane).cloned() {
            release_active(&mut st.active, ls.path_id);
            ls.path_id = None;
            st.lanes.insert(lane.to_string(), ls);
        }
    }

    /// Snapshot for diagnostics/tests.
    pub fn lane_path_fails(&self, lane: &str) -> u32 {
        self.lock()
            .lanes
            .get(lane)
            .map(|state| state.path_fails)
            .unwrap_or(0)
    }

    /// Current active lane count per configured path (tests/diagnostics).
    pub fn active_counts(&self) -> Vec<usize> {
        self.lock().active.clone()
    }
}

fn cooling(st: &SelectorState, id: usize, now: Instant) -> bool {
    st.cooldown_until
        .get(id)
        .and_then(|until| *until)
        .map(|until| until > now)
        .unwrap_or(false)
}

fn release_active(active: &mut [usize], id: Option<usize>) {
    if let Some(id) = id {
        if let Some(slot) = active.get_mut(id) {
            *slot = slot.saturating_sub(1);
        }
    }
}

fn pick_least_used(st: &mut SelectorState, now: Instant) -> Option<usize> {
    let len = st.active.len();
    if len == 0 {
        return None;
    }
    let mut best = None;
    let mut best_count = usize::MAX;
    for offset in 0..len {
        let id = (st.cursor + offset) % len;
        if cooling(st, id, now) {
            continue;
        }
        if st.active[id] < best_count {
            best = Some(id);
            best_count = st.active[id];
            if best_count == 0 {
                break;
            }
        }
    }
    if let Some(id) = best {
        st.cursor = (id + 1) % len;
    }
    best
}

/// Redact credentials from a path before it appears in an error message.
fn redact_path(spec: &str) -> String {
    if let Some(index) = spec.find("://") {
        let scheme = &spec[..index + 3];
        return match spec[index + 3..].rsplit_once('@') {
            Some((_, host)) => format!("{scheme}***@{host}"),
            None => format!("{scheme}***"),
        };
    }
    match spec.rsplit_once('@') {
        Some((_, host)) => format!("***@{host}"),
        None => spec.to_string(),
    }
}

fn strip_scheme<'a>(spec: &'a str, scheme: &str) -> Option<&'a str> {
    let head = spec.get(..scheme.len())?;
    if head.eq_ignore_ascii_case(scheme) {
        Some(&spec[scheme.len()..])
    } else {
        None
    }
}

/// Split `host:port` / `[v6]:port`. `allow_zero_port` is for WireGuard
/// endpoints (normalized to 2408 by the caller); proxy addresses must not
/// carry port 0.
fn split_host_port(value: &str, allow_zero_port: bool) -> Result<(String, u16), String> {
    let value = value.trim();
    if value.is_empty() {
        return Err("missing host:port".into());
    }
    if let Some(rest) = value.strip_prefix('[') {
        let (host, tail) = rest
            .split_once(']')
            .ok_or_else(|| format!("unterminated IPv6 literal in {value:?}"))?;
        let port = tail
            .strip_prefix(':')
            .ok_or_else(|| format!("missing :port after IPv6 literal in {value:?}"))?;
        if host.is_empty() || host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(format!("invalid IPv6 literal in {value:?}"));
        }
        return Ok((host.to_string(), parse_port(port, value, allow_zero_port)?));
    }
    let (host, port) = value
        .rsplit_once(':')
        .ok_or_else(|| format!("missing :port in {value:?}"))?;
    if host.is_empty() {
        return Err(format!("missing host in {value:?}"));
    }
    if host.contains(':') {
        return Err(format!(
            "IPv6 literals must be bracketed in {value:?} (e.g. [2606:4700::1]:2408)"
        ));
    }
    Ok((host.to_string(), parse_port(port, value, allow_zero_port)?))
}

fn parse_port(port: &str, whole: &str, allow_zero: bool) -> Result<u16, String> {
    let port: u16 = port
        .parse()
        .map_err(|_| format!("invalid port in {whole:?}"))?;
    if port == 0 && !allow_zero {
        return Err(format!("port 0 is not a usable relay port in {whole:?}"));
    }
    Ok(port)
}

fn hex_nibble(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(format!("invalid percent escape byte {byte:#04x}")),
    }
}

fn percent_decode(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err("truncated percent escape".into());
            }
            let hi = hex_nibble(bytes[index + 1])?;
            let lo = hex_nibble(bytes[index + 2])?;
            out.push(hi * 16 + lo);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "percent escape does not decode to UTF-8".into())
}

fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
    use base64::engine::general_purpose;
    let engines = [
        general_purpose::URL_SAFE,
        general_purpose::URL_SAFE_NO_PAD,
        general_purpose::STANDARD,
        general_purpose::STANDARD_NO_PAD,
    ];
    for engine in engines {
        if let Ok(bytes) = engine.decode(input) {
            return Ok(bytes);
        }
    }
    Err("not valid URL-safe or standard base64".into())
}

/// Convenience: an IP literal or a hostname target for tests/diagnostics.
pub fn ip_target(addr: SocketAddr) -> EndpointTarget {
    EndpointTarget::Ip(addr)
}

/// Convenience: preferred target family (`None` for hostnames).
pub fn target_ip(target: &EndpointTarget) -> Option<IpAddr> {
    match target {
        EndpointTarget::Ip(addr) => Some(addr.ip()),
        EndpointTarget::Host { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn socks(server: &str) -> TransportPath {
        TransportPath::Ss(SsPath {
            server: server.to_string(),
            port: 8388,
            method: SsMethod::Aes256Gcm,
            password: "pw".into(),
        })
    }

    #[test]
    fn parses_socks_forms_and_redacts_credentials() {
        let bare = TransportPath::parse("1.2.3.4:1080").unwrap();
        match &bare {
            TransportPath::Socks5(path) => {
                assert_eq!(path.server, "1.2.3.4");
                assert_eq!(path.port, 1080);
                assert!(path.auth.is_none());
            }
            other => panic!("unexpected {other:?}"),
        }
        let auth = TransportPath::parse("socks5://user:pa:ss@5.6.7.8:1081").unwrap();
        match &auth {
            TransportPath::Socks5(path) => {
                let auth = path.auth.as_ref().unwrap();
                assert_eq!(auth.username, "user");
                assert_eq!(auth.password, "pa:ss");
                assert_eq!(path.port, 1081);
            }
            other => panic!("unexpected {other:?}"),
        }
        let text = format!("{auth:?}");
        assert!(!text.contains("pa:ss"), "debug leaked password: {text}");
        assert!(TransportPath::parse("direct").unwrap().is_direct());
        assert!(TransportPath::parse("socks5://host").is_err());
        assert!(TransportPath::parse("http://host:1").is_err());
    }

    #[test]
    fn parses_ss_plain_sip002_and_legacy_base64() {
        let plain = SsPath::parse("ss://aes-256-gcm:pw@1.2.3.4:8388").unwrap();
        assert_eq!(plain.method, SsMethod::Aes256Gcm);
        assert_eq!(plain.password, "pw");
        assert_eq!(plain.port, 8388);

        // Go splits the SS URL at the LAST '@'; a password may contain one.
        let weird = SsPath::parse("ss://aes-256-gcm:p@ss:word@1.2.3.4:8388").unwrap();
        assert_eq!(weird.password, "p@ss:word");

        // SIP002: base64(method:password) in the userinfo, URL-safe no pad.
        let userinfo = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode("chacha20-ietf-poly1305:s3cret");
        let sip = SsPath::parse(&format!("ss://{userinfo}@[2606:4700::1]:8388")).unwrap();
        assert_eq!(sip.method, SsMethod::Chacha20IetfPoly1305);
        assert_eq!(sip.password, "s3cret");
        assert_eq!(sip.server, "2606:4700::1");

        // Legacy whole-body base64(method:password@host:port).
        let legacy =
            base64::engine::general_purpose::STANDARD.encode("aes-128-gcm:pw@9.9.9.9:1080");
        let parsed = SsPath::parse(&format!("ss://{legacy}")).unwrap();
        assert_eq!(parsed.method, SsMethod::Aes128Gcm);
        assert_eq!(parsed.server, "9.9.9.9");

        assert!(SsPath::parse("ss://rc4-md5:pw@1.2.3.4:1").is_err());
        assert!(SsPath::parse("ss://aes-256-gcm:@1.2.3.4:1").is_err());
        assert!(SsPath::parse("ss://aes-256-gcm:pw@1.2.3.4:1/?plugin=obfs").is_err());
        let text = format!(
            "{:?}",
            SsPath::parse("ss://aes-256-gcm:pw@1.2.3.4:8388").unwrap()
        );
        assert!(!text.contains("pw"), "debug leaked password: {text}");
    }

    #[test]
    fn endpoint_target_parses_ipv4_ipv6_and_hostname() {
        assert_eq!(
            EndpointTarget::parse("162.159.192.10:2408").unwrap(),
            EndpointTarget::Ip("162.159.192.10:2408".parse().unwrap())
        );
        assert_eq!(
            EndpointTarget::parse("[2606:4700:110::1]:2408").unwrap(),
            EndpointTarget::Ip("[2606:4700:110::1]:2408".parse().unwrap())
        );
        assert_eq!(
            EndpointTarget::parse("engage.cloudflareclient.com:2408").unwrap(),
            EndpointTarget::Host {
                host: "engage.cloudflareclient.com".into(),
                port: 2408
            }
        );
        assert!(EndpointTarget::parse("2606:4700::1:2408").is_err());
    }

    #[test]
    fn ten_lanes_spread_over_three_paths() {
        let selector = PathSelector::new(
            vec![socks("p0"), socks("p1"), socks("p2")],
            PathPolicy::default(),
        );
        let mut counts = [0usize; 3];
        for i in 0..10 {
            let (choice, _) = selector.begin(&format!("lane-{i}"));
            let id = choice.path_id.expect("real path");
            counts[id] += 1;
            assert!(!choice.is_direct());
            assert_eq!(selector.success(&format!("lane-{i}")), 0);
        }
        let mut sorted = counts;
        sorted.sort_unstable();
        assert_eq!(sorted, [3, 3, 4], "counts {counts:?}");
        assert_eq!(selector.active_counts(), counts.to_vec());
    }

    #[test]
    fn failure_excludes_path_and_falls_back_to_direct() {
        let selector = PathSelector::new(
            vec![socks("p0"), socks("p1"), socks("p2")],
            PathPolicy {
                direct_after_path_fails: 2,
                failure_cooldown: Duration::from_secs(60),
            },
        );
        let lane = "lane-a";
        let (first, fails) = selector.begin(lane);
        assert_eq!(first.path_id, Some(0));
        assert_eq!(fails, 0);
        let (second, fails) = selector.failure(lane);
        assert_eq!(second.path_id, Some(1), "failed path must be excluded");
        assert_eq!(fails, 1);
        let (third, fails) = selector.failure(lane);
        assert_eq!(fails, 2);
        assert!(third.is_direct(), "must fall back to direct after 2 fails");
        // A different lane must not be handed the two cooling paths.
        let (other, _) = selector.begin("lane-b");
        assert_eq!(other.path_id, Some(2));
        // The failed lane stays direct across further begins.
        let (again, fails) = selector.begin(lane);
        assert!(again.is_direct());
        assert_eq!(fails, 2);
        assert_eq!(selector.lane_path_fails(lane), 2);
    }

    #[test]
    fn reuses_lane_path_across_release_and_restart() {
        let selector = PathSelector::new(
            vec![socks("p0"), socks("p1"), socks("p2")],
            PathPolicy::default(),
        );
        let (first, _) = selector.begin("lane-a");
        assert_eq!(first.path_id, Some(0));
        assert_eq!(selector.active_counts(), vec![1, 0, 0]);
        // Rotation calls begin again without release: no double count.
        let (same, _) = selector.begin("lane-a");
        assert_eq!(same.path_id, Some(0));
        assert_eq!(selector.active_counts(), vec![1, 0, 0]);
        selector.release("lane-a");
        assert_eq!(selector.active_counts(), vec![0, 0, 0]);
        // A restarted lane resumes the same path even though others are free.
        let (resumed, _) = selector.begin("lane-a");
        assert_eq!(resumed.path_id, Some(0));
    }

    #[test]
    fn empty_paths_are_direct() {
        let selector = PathSelector::new(Vec::new(), PathPolicy::default());
        let (choice, fails) = selector.begin("lane");
        assert!(choice.is_direct());
        assert_eq!(fails, 0);
        assert_eq!(selector.max_attempts(), 1);
    }
}
