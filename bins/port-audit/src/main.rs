//! Contract-map audit for the Go -> Rust port.
//!
//! This is the executable form of `docs/PORTING-RULES.ru.md`: it refuses a
//! contract that has no anchors, no probe, or an impossible status. It does
//! not run the judge; it verifies that the map itself cannot lie by omission.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct Contract {
    id: String,
    kind: String,
    priority: String,
    upstream: Anchor,
    rust: Anchor,
    contract: String,
    #[serde(default)]
    inputs: Vec<String>,
    #[serde(default)]
    outputs: Vec<String>,
    #[serde(default)]
    errors: Vec<String>,
    #[serde(default)]
    state: Vec<String>,
    probe: String,
    status: String,
    #[serde(default)]
    evidence: Vec<String>,
    #[serde(default)]
    divergence: String,
}

#[derive(Debug, Deserialize)]
struct Anchor {
    #[serde(default)]
    file: String,
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    lines: String,
}

fn contract_files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut files = Vec::new();
    let entries = fs::read_dir(dir).map_err(|err| format!("{}: {err}", dir.display()))?;
    for entry in entries {
        let path = entry
            .map_err(|err| format!("{}: {err}", dir.display()))?
            .path();
        if path.extension().is_some_and(|ext| ext == "json") {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

fn non_empty(value: &str) -> bool {
    !value.trim().is_empty()
}

fn check_anchor(where_: &str, anchor: &Anchor, errors: &mut Vec<String>) {
    if !non_empty(&anchor.file) {
        errors.push(format!("{where_}.file is empty"));
    }
    if !non_empty(&anchor.lines) {
        errors.push(format!("{where_}.lines is empty"));
    }
    if !non_empty(&anchor.symbol) {
        errors.push(format!("{where_}.symbol is empty"));
    }
}

fn main() {
    let root = std::env::var("RR_PORT_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."));
    let port = root.join("port");
    let mut errors = Vec::new();
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut ids = BTreeMap::new();

    let lock = port.join("UPSTREAM.lock");
    let lock_text = match fs::read_to_string(&lock) {
        Ok(text) => text,
        Err(err) => {
            eprintln!("port-audit: cannot read {}: {err}", lock.display());
            std::process::exit(1);
        }
    };
    for key in [
        "source_ai_router",
        "commit_ai_router",
        "md5_ai_router",
        "source_warp_router",
        "commit_warp_router",
        "md5_warp_router",
        "captured",
    ] {
        if !lock_text
            .lines()
            .any(|line| line.starts_with(&format!("{key}=")))
        {
            errors.push(format!("UPSTREAM.lock: missing {key}"));
        }
    }

    let dir = port.join("contracts");
    let files = match contract_files(&dir) {
        Ok(files) => files,
        Err(err) => {
            eprintln!("port-audit: {err}");
            std::process::exit(1);
        }
    };
    if files.is_empty() {
        errors.push("port/contracts: no contracts".to_owned());
    }

    for path in files {
        let name = path
            .strip_prefix(&root)
            .unwrap_or(&path)
            .display()
            .to_string();
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(err) => {
                errors.push(format!("{name}: read: {err}"));
                continue;
            }
        };
        let contract: Contract = match serde_json::from_str(&text) {
            Ok(contract) => contract,
            Err(err) => {
                errors.push(format!("{name}: parse: {err}"));
                continue;
            }
        };
        if !non_empty(&contract.id) {
            errors.push(format!("{name}: id is empty"));
        }
        if let Some(previous) = ids.insert(contract.id.clone(), name.clone()) {
            errors.push(format!(
                "{name}: duplicate id {:?} (also {previous})",
                contract.id
            ));
        }
        if !non_empty(&contract.kind) {
            errors.push(format!("{name}: kind is empty"));
        }
        if !matches!(contract.priority.as_str(), "P0" | "P1" | "P2") {
            errors.push(format!("{name}: invalid priority {:?}", contract.priority));
        }
        if !non_empty(&contract.contract) {
            errors.push(format!("{name}: contract is empty"));
        }
        check_anchor(
            &format!("{name}: upstream"),
            &contract.upstream,
            &mut errors,
        );
        check_anchor(&format!("{name}: rust"), &contract.rust, &mut errors);
        if contract.inputs.is_empty() {
            errors.push(format!("{name}: inputs is empty"));
        }
        if contract.outputs.is_empty() {
            errors.push(format!("{name}: outputs is empty"));
        }
        if !non_empty(&contract.probe) {
            errors.push(format!("{name}: probe is empty"));
        }
        if contract.errors.is_empty() {
            errors.push(format!("{name}: errors is empty"));
        }
        if contract.state.is_empty() {
            errors.push(format!("{name}: state is empty"));
        }
        if !matches!(
            contract.status.as_str(),
            "missing" | "partial" | "contract" | "better" | "rejected"
        ) {
            errors.push(format!("{name}: invalid status {:?}", contract.status));
        }
        if matches!(contract.status.as_str(), "contract" | "better" | "rejected") {
            if contract.evidence.is_empty() {
                errors.push(format!(
                    "{name}: status {} requires evidence",
                    contract.status
                ));
            }
            if !root.join(&contract.probe).is_file() {
                errors.push(format!(
                    "{name}: status {} requires probe file {}",
                    contract.status, contract.probe
                ));
            }
        }
        if matches!(contract.status.as_str(), "better" | "rejected") {
            if !non_empty(&contract.divergence) || contract.divergence == "none" {
                errors.push(format!(
                    "{name}: status {} requires a divergence reason",
                    contract.status
                ));
            }
        }
        if contract.status == "missing" && !contract.evidence.is_empty() {
            errors.push(format!("{name}: missing cannot have evidence"));
        }
        *counts.entry(contract.status).or_default() += 1;
    }

    println!("port-audit: {} contracts", ids.len());
    for (status, count) in &counts {
        println!("  {status}: {count}");
    }
    if errors.is_empty() {
        println!("port-audit: OK");
    } else {
        for err in &errors {
            eprintln!("port-audit: FAIL: {err}");
        }
        std::process::exit(1);
    }
}
