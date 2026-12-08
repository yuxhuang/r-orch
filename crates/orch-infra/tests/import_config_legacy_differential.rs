//! Issue 146 (tab-led and whitespace-led config streams): the bounded config check may be
//! stricter than 1.0's effective reader, but it must never accept a `config.yml` that 1.0
//! refuses, and where both accept it must see the same `scheduling.max_concurrent_agents`.
//! The inputs are every prefix, body and suffix combination of a small set of synthetic
//! fragments that put tabs, vertical tabs, escapes, byte order marks, no-break and
//! line-end characters first, last and in the middle of a stream. Synthetic only.
use orch_infra::import::preflight::{Options, SystemProbe, preflight};
use orch_infra::storage::{FileConfigStore, Paths};
use std::{fs, sync::Arc};

const PREFIXES: [&str; 20] = [
    "",
    "\t",
    " \t",
    "\t ",
    "\u{b}",
    "\u{c}",
    "\u{1b}",
    "\u{feff}",
    "\u{feff}\t",
    "\u{a0}",
    "\u{2003}",
    "\r",
    "\u{85}",
    "\u{2028}",
    "\u{0}",
    "\r\n",
    "\n",
    "\n\t",
    "# c\n",
    "# c\n\t",
];
const BODIES: [&str; 34] = [
    "{}\n",
    "a: 1\n",
    "scheduling:\n  max_concurrent_agents: 3\n",
    "scheduling: {max_concurrent_agents: 3}\n",
    "# c\n",
    "---\n{}\n",
    "--- \t\n{}\n",
    "---\tscheduling: {max_concurrent_agents: 3}\n",
    "key:\t1\n",
    "key: 1\t# c\n",
    "key: 1\t\n",
    "key:\n\tsub: 1\n",
    "key:\n  sub:\t1\n",
    "[1]\n",
    "{a:\tb}\n",
    "{a: b,\tc: d}\n",
    "- \tx\n",
    "a: |\n\tx\n",
    "a: |\n  x\n\t\n",
    "? a\n:\tb\n",
    "'a'\t: 1\n",
    "a:\t[1,\t2]\n",
    "a: 1\n\t\n",
    "a: 1\n\tb: 2\n",
    "a: 1\n#\tc\nb: 2\n",
    "a: \"x\ty\"\n",
    "a: x\ty\n",
    "...\n",
    "{}\n...\n",
    "{}\n\t...\n",
    "{}\n---\n{}\n",
    "{}\n\t---\n",
    "%YAML 1.2\n---\n{}\n",
    "\t%YAML 1.2\n---\n{}\n",
];
const SUFFIXES: [&str; 8] = [
    "",
    "\t",
    "\t\n",
    "\u{0}",
    "\u{b}",
    "\u{feff}",
    " \u{a0}\n",
    "\r\n",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accepted_config_is_one_1_0_accepts_with_the_same_run_cap_for_tab_and_whitespace_variants()
 {
    let mut both_accept = 0u32;
    let mut importer_stricter = 0u32;
    let mut both_refuse = 0u32;
    for prefix in PREFIXES {
        for body in BODIES {
            for suffix in SUFFIXES {
                let input = format!("{prefix}{body}{suffix}");
                let dir = tempfile::tempdir().unwrap();
                fs::create_dir(dir.path().join(".orchestry")).unwrap();
                fs::write(dir.path().join(".orchestry/config.yml"), input.as_bytes()).unwrap();
                let legacy = FileConfigStore::new(Paths::new(dir.path()))
                    .read_merged()
                    .await;
                let report = preflight(
                    dir.path().to_owned(),
                    Options::default(),
                    Arc::new(SystemProbe),
                )
                .await
                .unwrap();
                match (legacy, report.refused()) {
                    (Ok(effective), false) => {
                        both_accept += 1;
                        let expected = effective
                            .pointer("/scheduling/max_concurrent_agents")
                            .and_then(serde_json::Value::as_u64);
                        assert_eq!(report.run_cap, expected, "{input:?}");
                    }
                    (Ok(_), true) => importer_stricter += 1,
                    (Err(error), false) => panic!(
                        "the bounded check accepts a config 1.0 refuses ({error}): {input:?} -> {report:?}"
                    ),
                    (Err(_), true) => both_refuse += 1,
                }
            }
        }
    }
    // The property is not vacuous: each class occurs, the stricter one by design.
    assert!(both_accept >= 200, "both accept: {both_accept}");
    assert!(
        importer_stricter >= 1,
        "importer stricter: {importer_stricter}"
    );
    assert!(both_refuse >= 1000, "both refuse: {both_refuse}");
    println!(
        "config differential: both accept {both_accept}, importer stricter {importer_stricter}, both refuse {both_refuse}"
    );
}
