//! Durable wrouter control state: settings, account mirror, endpoint cache.

use rr_store::wrouter::{WrouterAccount, WrouterEndpoint, WrouterSettings, WrouterStore};
use rusqlite::Connection;

fn temp_store() -> (tempfile::TempDir, WrouterStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = WrouterStore::open(dir.path().join("wrouter.db")).unwrap();
    (dir, store)
}

fn account(id: &str) -> WrouterAccount {
    WrouterAccount {
        id: id.to_string(),
        created_at: "2026-12-12T00:00:00Z".to_string(),
        virtual_ip: "172.16.0.2".to_string(),
        state: String::new(),
    }
}

fn endpoint(addr: &str, rtt: i64, dead: bool) -> WrouterEndpoint {
    WrouterEndpoint {
        addr: addr.to_string(),
        rtt_ms: rtt,
        scanned_at: "2026-12-12T00:00:00Z".to_string(),
        colo: Some("KIV".to_string()),
        country: Some("MD".to_string()),
        lat: Some(47.0),
        lon: Some(29.0),
        dead,
        fail_count: i64::from(dead) * 2,
        last_probe: Some("2026-12-12T00:00:00Z".to_string()),
        last_ok: None,
    }
}

#[test]
fn settings_round_trip_and_partial_updates_preserve_other_fields() {
    let (_dir, store) = temp_store();
    assert!(store.settings().unwrap().is_none());

    store
        .set_account_selection("acct-b", "interval", 120)
        .unwrap();
    let settings = store.settings().unwrap().unwrap();
    assert_eq!(settings.active_account_id, "acct-b");
    assert_eq!(settings.rotate_mode, "interval");
    assert_eq!(settings.rotate_interval_s, 120);
    assert!(!settings.pool_enabled);

    // The pool mirror must not clobber the account registry state.
    store
        .set_pool_settings(true, 6, "sticky_slot", &["NL".into(), "DE".into()])
        .unwrap();
    let settings = store.settings().unwrap().unwrap();
    assert_eq!(settings.active_account_id, "acct-b");
    assert_eq!(settings.rotate_mode, "interval");
    assert!(settings.pool_enabled);
    assert_eq!(settings.pool_size, 6);
    assert_eq!(settings.pool_rotation, "sticky_slot");
    assert_eq!(settings.pool_countries, vec!["NL", "DE"]);

    // Endpoint selection must not clobber either group.
    store.set_selected_endpoint("162.159.192.1:2408").unwrap();
    let settings = store.settings().unwrap().unwrap();
    assert_eq!(settings.selected_endpoint, "162.159.192.1:2408");
    assert!(settings.pool_enabled);
    assert_eq!(settings.active_account_id, "acct-b");

    let full = WrouterSettings {
        active_account_id: "acct-a".into(),
        rotate_mode: "roundrobin".into(),
        rotate_interval_s: 300,
        mode: "proxy".into(),
        pool_enabled: false,
        pool_size: 3,
        pool_rotation: "per_connection".into(),
        pool_countries: vec!["US".into()],
        selected_endpoint: "162.159.195.1:890".into(),
    };
    store.save_settings(&full).unwrap();
    assert_eq!(store.settings().unwrap().unwrap(), full);
}

#[test]
fn account_mirror_tracks_selection_and_removals() {
    let (_dir, store) = temp_store();
    store
        .sync_accounts(&[account("acct-b"), account("acct-a")])
        .unwrap();
    let rows = store.list_accounts().unwrap();
    assert_eq!(
        rows.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        vec!["acct-a", "acct-b"]
    );
    assert!(rows.iter().all(|row| row.state == "idle"));

    store.set_account_selection("acct-b", "manual", 0).unwrap();
    let rows = store.list_accounts().unwrap();
    assert_eq!(rows[0].state, "idle");
    assert_eq!(rows[1].state, "active");

    // Reconciliation with the on-disk registry removes accounts that are
    // gone and keeps the selection marking correct.
    store.sync_accounts(&[account("acct-a")]).unwrap();
    let rows = store.list_accounts().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "acct-a");
    assert_eq!(rows[0].state, "idle");

    store.delete_account("acct-a").unwrap();
    assert!(store.list_accounts().unwrap().is_empty());
}

#[test]
fn endpoint_cache_survives_reopen_with_go_shape() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wrouter.db");
    {
        let store = WrouterStore::open(&path).unwrap();
        store
            .replace_endpoints(&[
                endpoint("162.159.192.1:2408", 90, true),
                endpoint("162.159.195.1:890", 10, false),
            ])
            .unwrap();
    }
    // WAL is persistent on the database file.
    let raw = Connection::open(&path).unwrap();
    let mode: String = raw
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode.to_ascii_lowercase(), "wal");
    drop(raw);

    let store = WrouterStore::open(&path).unwrap();
    let rows = store.list_endpoints().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].addr, "162.159.195.1:890", "live rows sort first");
    assert!(!rows[0].dead);
    assert_eq!(rows[0].colo.as_deref(), Some("KIV"));
    assert_eq!(rows[0].country.as_deref(), Some("MD"));
    assert_eq!(rows[0].lat, Some(47.0));
    assert!(rows[1].dead);
    assert_eq!(rows[1].fail_count, 2);

    // Replacing the cache honours deletions: the Go scanner writes the full
    // merged array, never a partial one.
    store
        .replace_endpoints(&[endpoint("162.159.195.1:890", 10, false)])
        .unwrap();
    assert_eq!(store.list_endpoints().unwrap().len(), 1);
}
