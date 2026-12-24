use super::*;
use orch_core::store::{Entity, Filter, PageRequest, Revision, Sort, Storage};
use orch_domain::TaskStatus;
use orch_infra::blob::BlobHash;

// SHA-256 pins the exact synthetic legacy inputs. The reverse control only
// changes the index after checking the original fixture bytes.
const FIXTURE: &[(&str, &[u8], &str)] = &[
    ("agents/_index.json", br###"[{"id":"agt_r39_shell"}]"###,
     "c7769cad918f4f856fdcfd0c85366ced46826430fc763a321a68dc941970fbb1"),
    ("agents/agt_r39_shell.yml", br###"id: agt_r39_shell
name: r39-shell
adapter: shell
config:
  command: 'test -n "${R39_CTL:-}" || exit 64; : > "$R39_CTL/ready"; n=0; while [ ! -e "$R39_CTL/release" ]; do n=$((n+1)); [ "$n" -le 6000 ] || exit 66; sleep 0.1; done; exit 7'
  approval_policy: manual
status: idle
stats:
  tasks_completed: 0
  tasks_failed: 0
  total_runs: 0
  total_runtime_ms: 0
"###,
     "4431c46996dc2f2810a91d35deeebafd8882b1db035b7fc22a77e39ccc2be303"),
    ("tasks/_index.json", br###"[{"id":"root"},{"id":"zulu"},{"id":"alpha"},{"id":"middle"}]"###,
     "30b2ed7646399834994837244e655211f85e9feeb9e070242acb3b7267faf56f"),
    ("tasks/alpha.yml", br###"id: alpha
title: synthetic
description: source file
status: todo
priority: 1
depends_on: [root]
created_at: '2025-01-01T00:00:00.000Z'
updated_at: '2025-01-01T00:00:00.000Z'
attempts: 0
max_attempts: 3
"###,
     "7e60d2f6725cb2c54df5da0435d7423ef0fae27460d988d515f25e03ea3750b8"),
    ("tasks/middle.yml", br###"id: middle
title: synthetic
description: source file
status: todo
priority: 1
depends_on: [root]
created_at: '2025-01-01T00:00:00.000Z'
updated_at: '2025-01-01T00:00:00.001Z'
attempts: 0
max_attempts: 3
"###,
     "bd3a98069bce2373db7047968d51d43054e0ee85a91ce78598d32b197dbde086"),
    ("tasks/root.yml", br###"id: root
title: synthetic
description: source file
status: todo
priority: 1
depends_on: []
created_at: '2025-01-01T00:00:00.000Z'
updated_at: '2025-01-01T00:00:00.000Z'
attempts: 0
max_attempts: 1
"###,
     "ba655893ee810b660c7a5c5503a799feff7b9cd67034968fb112b8b1e071c5f0"),
    ("tasks/zulu.yml", br###"id: zulu
title: synthetic
description: source file
status: todo
priority: 1
depends_on: [root]
created_at: '2025-01-01T00:00:00.000Z'
updated_at: '2025-01-01T00:00:00.000Z'
attempts: 0
max_attempts: 3
"###,
     "aa3b77d57bd9ff62db251aa587a8c37a21b030c9d42ece35c0d0abd890560273"),
];

const REVERSED_INDEX: &[u8] = br#"[{"id":"root"},{"id":"alpha"},{"id":"zulu"},{"id":"middle"}]"#;
const TIED: &str = "2025-01-01T00:00:00.000Z";
const NEWER: &str = "2025-01-01T00:00:00.001Z";

#[tokio::test]
async fn completed_r39_import_keeps_millisecond_and_source_tie_order_across_pages() {
    let _serial = SERIAL.lock().await;
    for reverse in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("r39-source");
        let destination = root.path().join("destination");
        let data_home = root.path().join("home");
        let tmp_dir = root.path().join("tmp");
        std::fs::create_dir(&tmp_dir).unwrap();
        for &(name, bytes, sha256) in FIXTURE {
            assert_eq!(BlobHash::of(bytes).to_string(), sha256, "{name}");
            let path = source.join(".orchestry").join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
        }
        let index = source.join(".orchestry/tasks/_index.json");
        if reverse {
            std::fs::write(&index, REVERSED_INDEX).unwrap();
        }
        let expected_index = std::fs::read(&index).unwrap();
        let outcome = import_offline(
            ImportRequest {
                source: source.clone(),
                data_home: data_home.clone(),
                data_dir: Some(destination.clone()),
                tmp_dir,
                socket: None,
                dry_run: false,
                resume: false,
                confirm_preapproval: false,
                assume_stopped: vec![],
                memory_limit: None,
            },
            Arc::new(AtomicBool::new(false)),
        )
        .await;
        assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
        assert!(!outcome.unfinished);
        assert_eq!(std::fs::read(index).unwrap(), expected_index);
        let project = paths::default_name(&source).unwrap();
        assert_eq!(
            std::fs::read_to_string(source.join(".orch-project")).unwrap(),
            format!("{project}\n"),
        );
        assert_eq!(
            paths::read_project_record(&data_home, &project).unwrap(),
            destination
        );

        let data = Arc::new(
            DataDir::acquire(
                &destination,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        let verified = orch_infra::import::completion::verify_completion(
            &destination,
            &project,
            &Budget::new(Default::default()),
        )
        .unwrap();
        assert_eq!(verified.completion.unwrap().0.project_id, project);

        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let view = storage
            .read(Caller {
                project,
                principal: Principal::Owner {
                    identity: "offline-test".into(),
                },
            })
            .await
            .unwrap();
        let filter = Filter::Tasks {
            status: None,
            goal: None,
        };
        let mut request = PageRequest {
            limit: 3,
            cursor: None,
            sort: Sort::Default,
            with_count: true,
        };
        let first = view.list(&filter, &request).await.unwrap();
        assert_eq!(first.items.len(), 3);
        assert_eq!(first.total, Some(4));
        request.cursor = first.next_cursor;
        assert!(request.cursor.is_some());
        let last = view.list(&filter, &request).await.unwrap();
        assert_eq!(last.items.len(), 1);
        assert_eq!(last.total, Some(4));
        assert!(last.next_cursor.is_none());

        let (first_tied, last_tied) = if reverse {
            ("alpha", "zulu")
        } else {
            ("zulu", "alpha")
        };
        for (row, (id, position, updated)) in first.items.into_iter().chain(last.items).zip([
            ("middle", 4, NEWER),
            ("root", 1, TIED),
            (first_tied, 2, TIED),
            (last_tied, 3, TIED),
        ]) {
            assert_eq!(row.entity.id(), id, "Default order (reverse={reverse})");
            assert_eq!(row.position, position, "{id}");
            assert_eq!(row.revision, Revision::ONE, "{id}");
            let Entity::Task(task) = row.entity else {
                panic!("expected a task")
            };
            assert_eq!(task.status, TaskStatus::Todo, "{id}");
            assert_eq!(task.created_at, TIED, "{id}");
            assert_eq!(task.updated_at, updated, "{id}");
            assert_eq!(task.attempts, 0, "{id}");
            if id == "root" {
                assert!(task.depends_on.is_empty());
                assert_eq!(task.max_attempts, 1);
            } else {
                assert_eq!(task.depends_on, ["root"], "{id}");
                assert_eq!(task.max_attempts, 3, "{id}");
            }
        }
        drop(view);
        storage.close().await.unwrap();
    }
}
