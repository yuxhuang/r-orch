//! Synthetic E54 corpus replay; installed only in the nightly reader checkout.

use super::document::{Limits, check_yaml, decode_yaml};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;

fn hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 || (0x7f..0xa0).contains(&(c as u32)) => {
                out.push_str(&format!("\\u{{{:x}}}", c as u32))
            }
            c => out.push(c),
        }
    }
    out
}

fn limits(variant: &str, text: &str) -> Limits {
    if variant == "default" {
        return Limits::YAML;
    }
    let p: HashMap<String, u64> = text
        .split(';')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').expect("param");
            (k.to_owned(), v.parse().expect("value"))
        })
        .collect();
    Limits {
        bytes: p["bytes"] as usize,
        depth: p["depth"],
        nodes: p["nodes"],
        aliases: p["aliases"],
        expanded_bytes: p["expanded_bytes"],
    }
}

#[tokio::test]
async fn e52_replay_importer_plan() {
    let (Ok(plan), Ok(out)) = (
        std::env::var("E52_PLAN_IMPORTER"),
        std::env::var("E52_OUT_IMPORTER"),
    ) else {
        return;
    };
    let blobs = std::env::var("E52_BLOBS").expect("E52_BLOBS");
    let plan = std::fs::read_to_string(plan).unwrap();
    let mut file = std::io::BufWriter::new(std::fs::File::create(out).unwrap());
    for (i, line) in plan.lines().enumerate() {
        let f: Vec<&str> = line.split('\t').collect();
        assert!(f.len() == 5, "plan row {i}: {line}");
        let bytes = std::fs::read(Path::new(&blobs).join(f[1])).unwrap();
        let lim = limits(f[3], f[4]);
        let (status, rule, limit, observed, value, chain) = match f[2] {
            "importer_check" => match check_yaml(&bytes, lim) {
                Ok(()) => (
                    "accept",
                    "-".to_owned(),
                    "-".to_owned(),
                    "-".to_owned(),
                    "-".to_owned(),
                    String::new(),
                ),
                Err(r) => (
                    "refuse",
                    r.rule.to_owned(),
                    r.limit.to_string(),
                    r.observed.to_string(),
                    "-".to_owned(),
                    r.detail,
                ),
            },
            "importer_decode" => match decode_yaml::<serde_yaml_ng::Value>(&bytes, lim).await {
                Ok(v) => (
                    "accept",
                    "-".to_owned(),
                    "-".to_owned(),
                    "-".to_owned(),
                    hex(format!("{v:?}").as_bytes()),
                    String::new(),
                ),
                Err(r) => (
                    "refuse",
                    r.rule.to_owned(),
                    r.limit.to_string(),
                    r.observed.to_string(),
                    "-".to_owned(),
                    r.detail,
                ),
            },
            other => panic!("unknown plan row {other}"),
        };
        writeln!(
            file,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            f[0],
            status,
            rule,
            limit,
            observed,
            value,
            esc(&chain)
        )
        .unwrap();
    }
    file.flush().unwrap();
}
