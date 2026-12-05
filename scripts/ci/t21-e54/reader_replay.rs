//! Synthetic E54 corpus replay; installed only in the nightly reader checkout.

use orch_core::definition_yaml::{
    AnchorFault, BudgetRefusal, SeparatorLedger, YamlLimits, parse_definition_yaml_bytes,
    parse_definition_yaml_bytes_scratch, parse_yaml_bytes, parse_yaml_bytes_scratch,
    parse_yaml_bytes_with,
};
use orch_core::error::Error;
use orch_infra::import::preflight::{Options, SystemProbe, preflight};
use orch_infra::storage::org_templates::{parse_document, parse_document_scratch};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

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

fn chain(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut next = e.source();
    while let Some(inner) = next {
        text.push_str(" <- ");
        text.push_str(&inner.to_string());
        next = inner.source();
    }
    text
}

fn rule_of(err: &Error) -> (String, String, String) {
    if let Error::Serde { source, .. } = err {
        if let Some(b) = source.downcast_ref::<BudgetRefusal>() {
            return (
                b.rule.to_owned(),
                b.limit.to_string(),
                b.observed.to_string(),
            );
        }
        if let Some(a) = source.downcast_ref::<AnchorFault>() {
            let b = a.refusal();
            return (
                b.rule.to_owned(),
                b.limit.to_string(),
                b.observed.to_string(),
            );
        }
    }
    ("-".into(), "-".into(), "-".into())
}

struct Res {
    status: &'static str,
    rule: String,
    limit: String,
    observed: String,
    value: String,
    chain: String,
}

fn accept(value: String) -> Res {
    Res {
        status: "accept",
        rule: "-".into(),
        limit: "-".into(),
        observed: "-".into(),
        value,
        chain: String::new(),
    }
}

fn refuse(err: &Error) -> Res {
    let (rule, limit, observed) = rule_of(err);
    Res {
        status: "refuse",
        rule,
        limit,
        observed,
        value: "-".into(),
        chain: chain(err),
    }
}

fn params(text: &str) -> HashMap<String, u64> {
    text.split(';')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or_else(|| panic!("bad param {p}"));
            (
                k.to_owned(),
                v.parse().unwrap_or_else(|_| panic!("bad value {p}")),
            )
        })
        .collect()
}

fn limits(p: &HashMap<String, u64>) -> YamlLimits {
    YamlLimits {
        source_bytes: p["source_bytes"] as usize,
        nodes: p["nodes"],
        scalar_bytes: p["scalar_bytes"],
        tag_bytes: p["tag_bytes"],
        depth: p["depth"],
        aliases: p["aliases"] as usize,
    }
}

async fn importer(bytes: &[u8], rel: &str) -> Res {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".orchestry").join(rel);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, bytes).unwrap();
    let report = preflight(
        dir.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await;
    let report = match report {
        Ok(r) => r,
        Err(e) => {
            return Res {
                status: "refuse",
                rule: "preflight_error".into(),
                limit: "-".into(),
                observed: "-".into(),
                value: "-".into(),
                chain: format!("{e}"),
            };
        }
    };
    let report = serde_json::to_value(&report).unwrap();
    match report["refusals"]["listed"]
        .as_array()
        .and_then(|a| a.first())
    {
        None => accept("-".into()),
        Some(f) => Res {
            status: "refuse",
            rule: f["rule"].as_str().unwrap_or("-").to_owned(),
            limit: f["limit"].as_u64().map_or("-".into(), |v| v.to_string()),
            observed: f["observed"].as_u64().map_or("-".into(), |v| v.to_string()),
            value: "-".into(),
            chain: f["detail"].as_str().unwrap_or("").to_owned(),
        },
    }
}

async fn run(entry: &str, variant: &str, params_text: &str, bytes: Vec<u8>) -> Res {
    let path = Path::new("doc.yml");
    let p = params(params_text);
    match (entry, variant) {
        ("shared", "default") => match parse_yaml_bytes(path, &bytes).await {
            Ok(v) => accept(hex(format!("{v:?}").as_bytes())),
            Err(e) => refuse(&e),
        },
        ("shared", "with") => match parse_yaml_bytes_with(path, &bytes, &limits(&p)).await {
            Ok(v) => accept(hex(format!("{v:?}").as_bytes())),
            Err(e) => refuse(&e),
        },
        ("shared", "scratch") => {
            let mut ledger = SeparatorLedger::new(p["ledger"] as usize);
            match parse_yaml_bytes_scratch(path, &bytes, &limits(&p), &mut ledger).await {
                Ok(v) => accept(hex(format!("{v:?}").as_bytes())),
                Err(e) => refuse(&e),
            }
        }
        ("strict", "default") => match parse_definition_yaml_bytes(path, &bytes).await {
            Ok(v) => accept(hex(v.to_string().as_bytes())),
            Err(e) => refuse(&e),
        },
        ("strict", "scratch") => {
            let mut walk = SeparatorLedger::new(p["walk"] as usize);
            let mut read = SeparatorLedger::new(p["read"] as usize);
            match parse_definition_yaml_bytes_scratch(path, &bytes, &mut walk, &mut read).await {
                Ok(v) => accept(hex(v.to_string().as_bytes())),
                Err(e) => refuse(&e),
            }
        }
        ("organization", "default") => match parse_document(path, &bytes).await {
            Ok(v) => accept(hex(v.to_string().as_bytes())),
            Err(e) => refuse(&e),
        },
        ("organization", "scratch") => {
            let mut walk = SeparatorLedger::new(p["walk"] as usize);
            let mut read = SeparatorLedger::new(p["read"] as usize);
            match parse_document_scratch(path, &bytes, &mut walk, &mut read).await {
                Ok(v) => accept(hex(v.to_string().as_bytes())),
                Err(e) => refuse(&e),
            }
        }
        ("importer_config", "default") => importer(&bytes, "config.yml").await,
        ("importer_task", "default") => importer(&bytes, "tasks/tsk_a.yml").await,
        other => panic!("unknown plan row {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e52_replay_plan() {
    let (Ok(plan), Ok(out)) = (std::env::var("E52_PLAN"), std::env::var("E52_OUT")) else {
        return;
    };
    let blobs = std::env::var("E52_BLOBS").expect("E52_BLOBS");
    let (shard, shards): (usize, usize) = match std::env::var("E52_SHARD") {
        Ok(s) => {
            let (a, b) = s.split_once('/').expect("E52_SHARD=i/n");
            (a.parse().unwrap(), b.parse().unwrap())
        }
        Err(_) => (0, 1),
    };
    let plan = std::fs::read_to_string(plan).unwrap();
    let mut file = std::io::BufWriter::new(std::fs::File::create(out).unwrap());
    for (i, line) in plan.lines().enumerate() {
        if i % shards != shard {
            continue;
        }
        let f: Vec<&str> = line.split('\t').collect();
        assert!(f.len() == 5, "plan row {i}: {line}");
        let bytes = std::fs::read(Path::new(&blobs).join(f[1])).unwrap();
        let (entry, variant, ptxt) = (f[2].to_owned(), f[3].to_owned(), f[4].to_owned());
        let task = tokio::spawn(async move { run(&entry, &variant, &ptxt, bytes).await });
        let res = match task.await {
            Ok(r) => r,
            Err(e) => Res {
                status: "panic",
                rule: "-".into(),
                limit: "-".into(),
                observed: "-".into(),
                value: "-".into(),
                chain: format!("{e}"),
            },
        };
        writeln!(
            file,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            f[0],
            res.status,
            res.rule,
            res.limit,
            res.observed,
            res.value,
            esc(&res.chain)
        )
        .unwrap();
    }
    file.flush().unwrap();
}
