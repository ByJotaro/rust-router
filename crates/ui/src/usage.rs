//! Usage analytics state for the 90/365-day tab.
//!
//! The snapshot carries a 90-day `UsageSnapshot`; `usage_analytics` and
//! `daily_usage` answers replace it for the selected window. A missing answer
//! keeps the snapshot or shows an error, but never fabricates a zero table.

use serde::Deserialize;

use crate::model::{
    PanelSnapshot, UiAction, UsageDay, UsageDayModel, UsageModel, UsageProvider, UsageTotals,
};

/// Metric drawn by the main usage chart. The selected range comes from
/// `UsageState::selected_days`; every value is read from the same daily rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UsageMetric {
    #[default]
    Requests,
    Tokens,
    Spend,
}

impl UsageMetric {
    pub fn label(self, lang: crate::i18n::Lang) -> &'static str {
        use crate::i18n::Lang;
        match (self, lang) {
            (Self::Requests, Lang::Ru) => "Запросы",
            (Self::Requests, Lang::En) => "Requests",
            (Self::Tokens, Lang::Ru) => "Токены",
            (Self::Tokens, Lang::En) => "Tokens",
            (Self::Spend, Lang::Ru) => "Расход",
            (Self::Spend, Lang::En) => "Spend",
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct UsagePayload {
    pub window_days: u32,
    pub totals: UsageTotals,
    pub days: Vec<UsageDay>,
    pub models: Vec<UsageModel>,
    pub providers: Vec<UsageProvider>,
    /// Per-model daily rows from `usage_analytics.per_day_model`.
    pub model_days: Vec<UsageDayModel>,
    pub days_loaded: bool,
    /// True once `usage_analytics` or `daily_usage` answered the selected
    /// window. A snapshot fallback only carries the fixed 90-day block.
    pub backend_loaded: bool,
    pub note: String,
}

impl UsagePayload {
    /// Charts and labels must agree on order even when the daemon returns
    /// `daily_usage.series` newest-first.
    fn sort_days(&mut self) {
        self.days.sort_by(|a, b| a.day.cmp(&b.day));
    }
}

#[derive(Clone, Debug)]
pub struct UsageState {
    pub selected_days: u32,
    pub metric: UsageMetric,
    pub payload: Option<UsagePayload>,
    pub loading: bool,
    pub error: Option<String>,
    pub requested_once: bool,
}

impl Default for UsageState {
    fn default() -> Self {
        Self {
            selected_days: 90,
            metric: UsageMetric::Requests,
            payload: None,
            loading: false,
            error: None,
            requested_once: false,
        }
    }
}

impl UsageState {
    pub fn select_days(&mut self, days: u32) {
        let days = days.clamp(1, 730);
        if days != self.selected_days {
            self.selected_days = days;
            self.payload = None;
            self.requested_once = false;
            self.error = None;
        }
    }

    pub fn analytics_action(&self) -> UiAction {
        UiAction::UsageAnalytics {
            days: self.selected_days,
        }
    }

    pub fn daily_action(&self) -> UiAction {
        UiAction::DailyUsage {
            days: self.selected_days,
        }
    }

    /// Fallback view: the action payload when loaded, otherwise the snapshot's
    /// 90-day block. A 365-day selection has no snapshot equivalent, which the
    /// caller must report as pending analytics rather than reuse 90-day zeros.
    pub fn view<'a>(&'a self, snap: Option<&'a PanelSnapshot>) -> UsagePayload {
        if let Some(payload) = &self.payload {
            return payload.clone();
        }
        let Some(snap) = snap else {
            return UsagePayload {
                window_days: self.selected_days,
                note: "no snapshot".to_owned(),
                ..UsagePayload::default()
            };
        };
        let note = if !snap.usage.available {
            "snapshot: ledger unavailable".to_owned()
        } else if self.selected_days > 90 {
            "snapshot only carries 90d; waiting for usage_analytics".to_owned()
        } else {
            "snapshot 90d".to_owned()
        };
        let mut payload = UsagePayload {
            // The snapshot only contains the last 90 days. A longer selected
            // window must not inherit the 365-day label while showing 90 days.
            window_days: self.selected_days.min(90),
            totals: snap.usage.totals_for(self.selected_days.min(90)),
            days: snap.usage_days.clone(),
            models: snap.usage_models.clone(),
            providers: snap.usage_providers.clone(),
            model_days: Vec::new(),
            days_loaded: !snap.usage_days.is_empty(),
            backend_loaded: false,
            note,
        };
        payload.sort_days();
        payload
    }

    pub fn apply_analytics(&mut self, data: &serde_json::Value) -> Result<(), String> {
        let wire = parse_analytics(data)?;
        let days = self.selected_days;
        let payload = self.payload.get_or_insert_with(UsagePayload::default);
        payload.window_days = days;
        if let Some(totals) = wire.totals.or(wire.usage) {
            payload.totals = totals;
        }
        let models = if wire.by_model.is_empty() {
            if wire.models.is_empty() {
                wire.usage_models
            } else {
                wire.models
            }
        } else {
            wire.by_model
        };
        if !models.is_empty() {
            payload.models = models;
        }
        let providers = if wire.by_provider.is_empty() {
            if wire.providers.is_empty() {
                wire.usage_providers
            } else {
                wire.providers
            }
        } else {
            wire.by_provider
        };
        if !providers.is_empty() {
            payload.providers = providers;
        }
        if !wire.per_day_model.is_empty() {
            payload.model_days = wire.per_day_model;
        }
        if !wire.series.is_empty() {
            payload.days = wire.series;
            payload.days_loaded = true;
        }
        payload.sort_days();
        payload.backend_loaded = payload.days_loaded;
        payload.note = "usage_analytics".to_owned();
        Ok(())
    }

    pub fn apply_daily(&mut self, data: &serde_json::Value) -> Result<(), String> {
        let (days, available, total_requests) = parse_daily(data)?;
        let selected = self.selected_days;
        let payload = self.payload.get_or_insert_with(UsagePayload::default);
        payload.window_days = selected;
        payload.days = days;
        payload.days_loaded = true;
        payload.sort_days();
        payload.backend_loaded = payload.days_loaded;
        payload.note = if available {
            format!("daily_usage · {total_requests} req")
        } else {
            "daily_usage: ledger unavailable".to_owned()
        };
        Ok(())
    }

    /// Daily request series for the existing sparkline widget.
    pub fn request_series(payload: &UsagePayload) -> Vec<f32> {
        payload
            .days
            .iter()
            .map(|day| day.requests.max(0) as f32)
            .collect()
    }

    /// Daily completion-token series; `daily_usage.series` carries no errors.
    pub fn completion_series(payload: &UsagePayload) -> Vec<f32> {
        payload
            .days
            .iter()
            .map(|day| day.completion.max(0) as f32)
            .collect()
    }

    /// Main chart series for the selected metric. Spend is returned in cents
    /// so the axis and tooltip can format currency without losing precision.
    pub fn metric_series(payload: &UsagePayload, metric: UsageMetric) -> Vec<f64> {
        payload
            .days
            .iter()
            .map(|day| match metric {
                UsageMetric::Requests => day.requests.max(0) as f64,
                UsageMetric::Tokens => {
                    day.prompt.max(0).saturating_add(day.completion.max(0)) as f64
                }
                UsageMetric::Spend => day.cost_cents.max(0) as f64,
            })
            .collect()
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
struct UsageWire {
    totals: Option<UsageTotals>,
    usage: Option<UsageTotals>,
    by_model: Vec<UsageModel>,
    by_provider: Vec<UsageProvider>,
    series: Vec<UsageDay>,
    models: Vec<UsageModel>,
    usage_models: Vec<UsageModel>,
    providers: Vec<UsageProvider>,
    usage_providers: Vec<UsageProvider>,
    per_day_model: Vec<UsageDayModel>,
}

fn parse_analytics(data: &serde_json::Value) -> Result<UsageWire, String> {
    if data.is_null() {
        return Err("usage payload is empty".to_owned());
    }
    if let Ok(wire) = serde_json::from_value::<UsageWire>(data.clone()) {
        if wire.totals.is_some()
            || wire.usage.is_some()
            || !wire.by_model.is_empty()
            || !wire.by_provider.is_empty()
            || !wire.series.is_empty()
            || !wire.models.is_empty()
        {
            return Ok(wire);
        }
    }
    // Some daemons answer `usage_analytics` with the totals object directly.
    let totals: UsageTotals =
        serde_json::from_value(data.clone()).map_err(|err| format!("usage_analytics: {err}"))?;
    Ok(UsageWire {
        totals: Some(totals),
        ..UsageWire::default()
    })
}

fn parse_daily(data: &serde_json::Value) -> Result<(Vec<UsageDay>, bool, i64), String> {
    #[derive(Deserialize, Default)]
    #[serde(default)]
    struct Wire {
        available: bool,
        requests: i64,
        series: Vec<UsageDay>,
        usage_days: Vec<UsageDay>,
    }
    if data.is_array() {
        let rows: Vec<UsageDay> =
            serde_json::from_value(data.clone()).map_err(|err| format!("daily_usage: {err}"))?;
        return Ok((rows, true, 0));
    }
    let wire: Wire =
        serde_json::from_value(data.clone()).map_err(|err| format!("daily_usage: {err}"))?;
    let rows = if wire.series.is_empty() {
        wire.usage_days
    } else {
        wire.series
    };
    Ok((rows, wire.available, wire.requests))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn analytics_payload_merges_models_and_totals() {
        let mut state = UsageState::default();
        state
            .apply_analytics(&json!({
                "days": 90,
                "totals": {"requests": 10, "prompt": 100,
                           "completion": 50, "errors": 1, "cost_cents": 7},
                "by_model": [{"model": "muse", "requests": 4, "total": 20}],
                "by_provider": [{"provider": "opencode", "requests": 4, "total": 20}],
                "series": [{"day": "2026-12-11", "requests": 10, "prompt": 100,
                            "completion": 50, "cost_cents": 7}]
            }))
            .unwrap();
        let payload = state.payload.as_ref().unwrap();
        assert_eq!(payload.totals.requests, 10);
        assert_eq!(payload.totals.total_tokens(), 150);
        assert_eq!(payload.window_days, 90);
        assert_eq!(payload.models[0].model, "muse");
        assert_eq!(payload.providers[0].provider, "opencode");
        assert_eq!(payload.days[0].completion, 50);
    }

    #[test]
    fn daily_payload_accepts_contract_view() {
        let mut state = UsageState::default();
        state
            .apply_daily(&json!({
                "available": true,
                "days": 1,
                "requests": 7,
                "series": [{"day": "2026-12-11", "requests": 7, "completion": 30}]
            }))
            .unwrap();
        let payload = state.payload.as_ref().unwrap();
        assert_eq!(payload.days.len(), 1);
        assert_eq!(payload.days[0].requests, 7);
        assert_eq!(UsageState::request_series(payload), vec![7.0]);
        assert_eq!(UsageState::completion_series(payload), vec![30.0]);
    }

    #[test]
    fn switching_window_resets_payload_and_accepts_custom_ranges() {
        let mut state = UsageState {
            payload: Some(UsagePayload::default()),
            ..Default::default()
        };
        state.select_days(365);
        assert_eq!(state.selected_days, 365);
        assert!(state.payload.is_none());
        state.select_days(1);
        assert_eq!(state.selected_days, 1);
        state.select_days(30);
        assert_eq!(state.selected_days, 30);
        state.select_days(0);
        assert_eq!(state.selected_days, 1);
        state.select_days(5000);
        assert_eq!(state.selected_days, 730);
    }

    #[test]
    fn metric_series_map_requests_tokens_and_spend() {
        let payload = UsagePayload {
            days: vec![UsageDay {
                day: "2026-12-11".into(),
                requests: 7,
                prompt: 100,
                completion: 50,
                cost_cents: 25,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            UsageState::metric_series(&payload, UsageMetric::Requests),
            vec![7.0]
        );
        assert_eq!(
            UsageState::metric_series(&payload, UsageMetric::Tokens),
            vec![150.0]
        );
        assert_eq!(
            UsageState::metric_series(&payload, UsageMetric::Spend),
            vec![25.0]
        );
    }
}
