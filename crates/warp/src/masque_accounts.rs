//! Existing Cloudflare MASQUE account identities loaded from disk.
//!
//! Accounts created by `usque` are JSON files with `private_key` (base64 SEC1
//! P-256), `endpoint_pub_key` (PEM SPKI), `ipv4` and `ipv6`. Loading is
//! read-only: it never registers, rewrites, or deletes an account.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::masque::{decode_base64, parse_ipv4, parse_ipv6, MasqueConfig};

/// One existing MASQUE account identity.
#[derive(Clone, Debug)]
pub struct MasqueAccount {
    /// File stem (`usque-slot2`, `acct-0`, ...), used in logs only.
    pub name: String,
    /// SEC1 DER P-256 client private key.
    pub private_key_der: Vec<u8>,
    /// Server certificate SPKI pin.
    pub server_pubkey_spki: Vec<u8>,
    /// Tunnel-side IPv4 address assigned to this account.
    pub ipv4: std::net::Ipv4Addr,
    /// Tunnel-side IPv6 address assigned to this account.
    pub ipv6: std::net::Ipv6Addr,
}

impl MasqueAccount {
    /// Overlay this account's identity onto a fleet profile's server/SNI.
    pub fn apply_to(&self, config: &mut MasqueConfig) {
        config.private_key_der = self.private_key_der.clone();
        config.ipv4 = self.ipv4;
        config.ipv6 = self.ipv6;
        if !self.server_pubkey_spki.is_empty() {
            config.server_pubkey_spki = self.server_pubkey_spki.clone();
        }
    }
}

/// Load existing account JSON files from `dir` in natural filename order.
///
/// Non-account JSON files are ignored; files carrying account fields with a
/// malformed value fail loudly. Duplicate keys keep the first file in order.
pub fn load_masque_accounts(dir: impl AsRef<Path>) -> Result<Vec<MasqueAccount>, String> {
    let dir = dir.as_ref();
    let entries = fs::read_dir(dir)
        .map_err(|err| format!("read masque accounts dir {}: {err}", dir.display()))?;
    let mut files: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry =
            entry.map_err(|err| format!("read masque accounts dir {}: {err}", dir.display()))?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let is_json = path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"));
        if is_json {
            files.push(path);
        }
    }
    files.sort_by(|left, right| {
        natural_cmp(&file_stem(left), &file_stem(right)).then_with(|| left.cmp(right))
    });

    let mut accounts = Vec::new();
    let mut seen_keys: HashSet<Vec<u8>> = HashSet::new();
    for path in files {
        let raw = fs::read(&path)
            .map_err(|err| format!("read masque account file {}: {err}", path.display()))?;
        let doc: Value = serde_json::from_slice(&raw)
            .map_err(|err| format!("parse masque account file {}: {err}", path.display()))?;
        let Some(object) = doc.as_object() else {
            continue;
        };
        let (Some(private_key), Some(endpoint_pub_key), Some(ipv4), Some(ipv6)) = (
            object.get("private_key").and_then(Value::as_str),
            object.get("endpoint_pub_key").and_then(Value::as_str),
            object.get("ipv4").and_then(Value::as_str),
            object.get("ipv6").and_then(Value::as_str),
        ) else {
            continue;
        };
        let name = file_stem(&path);
        let private_key_der = decode_base64(private_key)
            .map_err(|err| format!("{}: private_key: {err}", path.display()))?;
        let server_pubkey_spki = decode_base64(endpoint_pub_key)
            .map_err(|err| format!("{}: endpoint_pub_key: {err}", path.display()))?;
        if private_key_der.is_empty() || server_pubkey_spki.is_empty() {
            return Err(format!("{}: empty MASQUE account key", path.display()));
        }
        let ipv4 = parse_ipv4(Some(ipv4)).map_err(|err| format!("{}: {err}", path.display()))?;
        let ipv6 = parse_ipv6(Some(ipv6)).map_err(|err| format!("{}: {err}", path.display()))?;
        if !seen_keys.insert(private_key_der.clone()) {
            tracing::warn!(
                path = %path.display(),
                account = %name,
                "skipping duplicate MASQUE account key"
            );
            continue;
        }
        accounts.push(MasqueAccount {
            name,
            private_key_der,
            server_pubkey_spki,
            ipv4,
            ipv6,
        });
    }
    if accounts.is_empty() {
        return Err(format!(
            "masque accounts dir {} has no valid account JSON files",
            dir.display()
        ));
    }
    Ok(accounts)
}

fn file_stem(path: &Path) -> String {
    path.file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_default()
        .to_string()
}

fn natural_cmp(left: &str, right: &str) -> Ordering {
    fn runs(value: &str) -> Vec<(&str, bool)> {
        let mut out = Vec::new();
        let mut start = 0usize;
        let mut digits: Option<bool> = None;
        for (index, ch) in value.char_indices() {
            let is_digit = ch.is_ascii_digit();
            match digits {
                None => {
                    digits = Some(is_digit);
                    start = index;
                }
                Some(previous) if previous != is_digit => {
                    out.push((&value[start..index], previous));
                    start = index;
                    digits = Some(is_digit);
                }
                _ => {}
            }
        }
        if let Some(previous) = digits {
            out.push((&value[start..], previous));
        }
        out
    }

    let left_runs = runs(left);
    let right_runs = runs(right);
    for (left_run, right_run) in left_runs.iter().zip(right_runs.iter()) {
        let order = match (left_run.1, right_run.1) {
            (true, true) => {
                let left_digits = left_run.0.trim_start_matches('0');
                let right_digits = right_run.0.trim_start_matches('0');
                left_digits
                    .len()
                    .cmp(&right_digits.len())
                    .then_with(|| left_digits.cmp(right_digits))
            }
            _ => left_run
                .0
                .to_ascii_lowercase()
                .cmp(&right_run.0.to_ascii_lowercase()),
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    left_runs
        .len()
        .cmp(&right_runs.len())
        .then_with(|| left.cmp(right))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "rr-masque-accounts-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn account_json(key: &str, ipv4: &str, ipv6: &str) -> String {
        format!(
            r#"{{"private_key":"{key}","endpoint_pub_key":"cHVibGlj","ipv4":"{ipv4}","ipv6":"{ipv6}"}}"#
        )
    }

    #[test]
    fn natural_order_walks_slot_numbers_in_sequence() {
        let mut names = vec![
            "usque-slot10",
            "usque-slot2",
            "usque-slot",
            "acct-10",
            "acct-2",
        ];
        names.sort_by(|a, b| natural_cmp(a, b));
        assert_eq!(
            names,
            [
                "acct-2",
                "acct-10",
                "usque-slot",
                "usque-slot2",
                "usque-slot10"
            ]
        );
    }

    #[test]
    fn loads_existing_account_files_in_order_and_deduplicates() {
        let dir = scratch("load");
        fs::write(
            dir.join("usque-slot10.json"),
            account_json("a2V5MTA=", "172.16.0.2/32", "2606:4700:110::10/128"),
        )
        .unwrap();
        fs::write(
            dir.join("usque-slot2.json"),
            account_json("a2V5Mg==", "172.16.0.2", "2606:4700:110::2"),
        )
        .unwrap();
        fs::write(
            dir.join("usque-slot.json"),
            account_json("a2V5MQ==", "172.16.0.2", "2606:4700:110::1"),
        )
        .unwrap();
        fs::write(
            dir.join("z-duplicate.json"),
            account_json("a2V5Mg==", "172.16.0.2", "2606:4700:110::2"),
        )
        .unwrap();
        fs::write(dir.join("state.json"), r#"{"active":"x"}"#).unwrap();
        fs::write(dir.join("notes.txt"), "not json").unwrap();

        let loaded = load_masque_accounts(&dir).unwrap();
        let names: Vec<&str> = loaded.iter().map(|account| account.name.as_str()).collect();
        assert_eq!(names, ["usque-slot", "usque-slot2", "usque-slot10"]);
        assert_eq!(loaded[0].private_key_der, b"key1".to_vec());
        assert_eq!(loaded[0].server_pubkey_spki, b"public".to_vec());
        assert_eq!(loaded[0].ipv4.to_string(), "172.16.0.2");
        assert_eq!(loaded[1].ipv6.to_string(), "2606:4700:110::2");
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn empty_account_directory_is_an_error() {
        let dir = scratch("empty");
        assert!(load_masque_accounts(&dir).is_err());
        let _ = fs::remove_dir_all(dir);
    }
}
