# UI API parity contract (Rust panel)

Status: implementation contract for the Go-parity panel work. All fields are
additive; unknown fields are ignored by older panel builds. Actions use the
existing `POST /api/v1/ui/actions` envelope. `ActionResult.data` carries the
structured payload for query/read actions.

## Snapshot additions

```jsonc
{
  "requests": [ /* existing recent rows, extended below */ ],
  "requests_total": 1488777,
  "usage": {
    "requests": 0, "errors": 0,
    "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
    "cache_read": 0, "cache_write": 0, "reasoning": 0,
    "cost_cents": 0, "window_days": 90
  },
  "usage_days": [
    {"day":"2026-12-11","requests":0,"errors":0,"prompt_tokens":0,"completion_tokens":0,
     "cache_read":0,"cache_write":0,"reasoning":0,"cost_cents":0}
  ],
  "usage_models": [
    {"model":"","provider":"","requests":0,"prompt_tokens":0,"completion_tokens":0,
     "total_tokens":0,"errors":0,"last_used":"","cost_cents":0}
  ],
  "usage_providers": [
    {"provider":"","requests":0,"prompt_tokens":0,"completion_tokens":0,
     "total_tokens":0,"errors":0,"cost_cents":0}
  ],
  "egress": [
    {"ts":"","kind":"","proxy":"","public_ip":"","provider":"","status":0,
     "message":"","latency_ms":0}
  ],
  "combos": [
    {"id":"","name":"","model":"","created_at":"","updated_at":"",
     "steps":[{"id":"","kind":"step","provider":"","model":"",
               "on":[],"to":"","stop":false,"quota_only":false}]}
  ],
  "bypass": {
    "running":false,"phase":"","started_at":"","finished_at":"",
    "fresh":0,"all_params":false,
    "catalog":[{"id":"","label":"","schema":{"old_string":"new_string"},
                "reverse":{"new_string":"old_string"}}],
    "active":{"tool_kit":"","ua":"","session":"","model":""},
    "lanes":[{"id":"","proxy":"","status":0,"model":"","err":""}],
    "rows":[{"id":"","kit":"","status":0,"public_ip":"","latency_ms":0,"err":""}],
    "error":""
  },
  "config_yaml": "<redacted YAML>",
  "health": [
    {"provider":"","route":"","transport":"","latency_ms":0,"http_status":0,"ok":false,"error":""}
  ],
  "providers": [
    {
      "name":"opencode",
      "timeout_s":300,
      "auth_mode":"public",
      "user_agent":"",
      "responses_api":false,
      "responses_models":[],
      "key_swap":"",
      "error_policy":"",
      "cooldown_s":0,
      "model_reasoning":{"deepseek-v4.1-flash-free":"max"},
      "models_all":[{"id":"deepseek-v4.1-flash-free","enabled":true}],
      "keys":[{"id":"","masked":"","enabled":true,"default":false,"proxy":"",
               "healthy":true,"failures":0,"backoff_until_ms":0,
               "requests":0,"errors":0,"last_used_ms":null}]
    }
  ],
  "pool": {
    "lanes": [
      {"id":"","proxy":"","public_ip":"","group64":"","state":"up","score":0.0,
       "last_ok_ms":null,"last_error":"","requests":0,"errors":0,
       "account":"","rotations":0,"gate_status":0,"gate_retry_after":0,
       "gate_error":"","direct":false,"up_at_ms":null,"latency_ms":0}
    ]
  }
}
```

`RequestRow` additions:

```jsonc
{"account":"","group64":"","attempts":0,"waited_ms":0,"retry_ms":0,
 "combo_name":"","combo_path":""}
```

## Actions

Existing actions keep their names. New/extended actions:

```jsonc
{"action":"upsert_provider","name":"p","base_url":"...","provider_type":"openai-compatible",
 "models":[],"api_keys":[],"transport":"direct","proxy":null,"egress":null,
 "auth_mode":null,"user_agent":null,"headers":null,
 "disabled_models":null,"model_reasoning":null,
 "timeout_s":null,"responses_api":null,"responses_models":null,
 "key_swap":null,"error_policy":null}
```

Semantics: omitted/null fields preserve the current provider value; `api_keys: []`
keeps existing keys; `models: []` means wildcard; `disabled_models: []` clears;
`proxy: ""` clears a gate proxy. `transport` accepts `direct|gate|pool|cli|ss|socks5`
(the last four map onto the gate transport). Response data:
`{name,base_url,models,transport,proxy,auth_mode,timeout_s,persisted,config_path,warnings}`.

```jsonc
{"action":"sync_provider_models","provider":"p","prune":false} // alias: model_sync
// data: {provider, models:[...], upstream:[...], added, removed, persisted}
{"action":"model_test","provider":"p","model":"m","prompt":"ping","max_tokens":16}
// data: {provider,requested_provider,model,requested_model,status,ok,ms,content_preview,usage,error}
{"action":"set_model_enabled","provider":"p","model":"m","enabled":false}
// alias: set_model_disabled with {"disabled":true}; data: {provider,model,disabled,disabled_models,persisted,live_applied}
{"action":"set_model_reasoning","provider":"p","model":"m","effort":"max"} // "" removes
// data: {provider,model,effort,model_reasoning,persisted,live_applied}
{"action":"config_get"} // data: {config:"<redacted YAML>", path}
{"action":"save_config","config":"<full YAML>"} // alias: config_save; data: {path, applied:false}
{"action":"reload_config"} // truthful error: restart the daemon
{"action":"query_requests","limit":200,"offset":0,"model":"","status":"","since":"","q":""}
{"action":"request_detail","id":123}
{"action":"export_logs","kind":"request","format":"csv","limit":5000,"model":"","status":"","since":"","q":""}
{"action":"query_egress","limit":200,"since":""}
{"action":"usage_analytics","days":90}
{"action":"daily_usage","days":365}
{"action":"healthcheck","provider":null}
{"action":"clear_logs","kind":"request"} // legacy no-kind clears the daemon ring
{"action":"combo_list"} // data: {combos:[...], count}
{"action":"combo_save","combo":{"id":"","name":"","model":"","steps":[{"id":"","kind":"step","provider":"","model":"","on":[],"to":"","stop":false,"quota_only":false,"params":null}]}}
// Also accepts flattened {"id","name","model","steps"} next to "action".
// data: {combo:{id,name,model,created_at,updated_at,steps}}; empty id upserts by name, numeric id updates it
{"action":"combo_delete","id":"12"} // data: {id}
{"action":"combo_test","id":"","model":"","prompt":"ping","max_tokens":16,"stop_on_error":true,
 "steps":[{"id":"","kind":"step","provider":"","model":"","on":[],"to":"","stop":false,"quota_only":false}]}
// data: {combo_name, model, ok, elapsed_ms, steps:[{step,kind,provider,requested_provider,model,
//        status,ok,skipped,ms,content_preview,usage,error}]}
// `on` gates a step on the previous outcome: always/*, success, error, or an error class.
// Graph rules: unique ids (implicit n1..nN), <=64 steps, forward-only `to`, no cycles.
{"action":"bypass_catalog"}
// data: {catalog:[{id,axis,value,label,schema,reverse}], active, template, default_model,
//        feature_enabled, recipe:"base -> variant -> base"}
{"action":"bypass_state"} // data: live sweep store {running,phase,started_at,finished_at,fresh,lanes,rows,active,error}
{"action":"bypass_run","fresh":8,"model":"deepseek-v4.1-flash-free","all_params":false}
// validates/clamps the form; starts the sweep against the current pool (disabled only by
// RR_BYPASS_DISABLE or legacy RR_BYPASS_RUN=0); data: the live state. Poll bypass_state
// until phase=done, then apply the winning row.
{"action":"bypass_apply","id":""} // adopts the winning row: persists bypass_override.json and the
// active identity (tool_kit/ua/session/model); data: the live state incl. active
{"action":"bypass_reset"} // clears the active identity and removes bypass_override.json; data: the live state
{"action":"proxy_connect","server":""} // wrouter POST /api/v1/connect; empty server lets wrouter pick;
// data: {status,message}; without a configured pool it is a stated ok:false refusal, not a 501
{"action":"proxy_disconnect"} // wrouter POST /api/v1/disconnect; data: {status,message}
{"action":"rotate_pool","n":5}
{"action":"redraw_lane","proxy":""} // data: {proxy}; real pool /api/v1/pool/redraw result
{"action":"test_key","provider":"p","key_id":"<hash>","model":null}
// isolated provider-pinned Router::call 1-token chat; data: {provider,key_id,model,status,ok,ms,content_preview,error}
{"action":"set_key_enabled","name":"","enabled":false} // virtual key lifecycle; data: {name,enabled}
```

Read actions return `ActionResult.data`; the panel must render an honest
empty/unsupported state when `ok=false` or `unavailable` names the subsystem.

## Panel acceptance

1. Add provider: button on Home providers card; form name/base/models/keys/
   transport/proxy; validates and shows the backend result.
2. Provider detail: model list with enable/disable, sync button, reasoning
   editor, timeout/auth/UA/responses fields; save preserves unrelated fields.
3. Request journal: filter by model/status/text, pagination, row detail with
   upstream attempts, export CSV/JSON, clear with confirm.
4. Usage tab: 90/365 window totals, per-model/per-provider tables, daily series.
5. Config: load redacted YAML, edit, validate/save; errors stay visible.
6. Combos: list/create/edit steps/delete, dry-run test result.
7. Bypass: catalog, run, live lane/row state, apply winner, reset.
8. Network: swap IP, mode, pool set, deep scan, logs/activity/connections,
   egress latency column.
9. Tray: Open/Test/Quit, left click opens the window, RU/EN labels.
10. No live ports; all integration checks use the test stand (`scripts/stand.ps1`).
