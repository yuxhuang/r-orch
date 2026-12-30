use std::sync::Arc;
use std::time::Duration;

use orch_proto::error::{ErrorCode, Execution};
use tokio::sync::watch;
use tokio::time::Instant;

use super::super::super::Host;
use super::super::JoinedHost;
use super::super::tests::fixture_facts;
use crate::session::intake::{Attached, Settled, StopAdmission, StopProgress};

struct AlreadySettled(Settled);

impl StopAdmission for AlreadySettled {
    fn admit(&self) -> Option<Attached> {
        let (_, progress) = watch::channel(StopProgress {
            accepted: true,
            settled: Some(self.0.clone()),
        });
        Some(Attached {
            progress,
            cutoff: Instant::now() + Duration::from_secs(1),
        })
    }
}

#[tokio::test]
async fn host_stop_preserves_the_latch_outcome() {
    let root = tempfile::tempdir().expect("a new invented project");
    let host = |settled| {
        JoinedHost::new(
            fixture_facts(
                root.path(),
                Box::new(|| Box::pin(std::future::pending())),
                Arc::new(AlreadySettled(settled)),
            ),
            Arc::new(orch_infra::clock::SystemClock),
        )
    };

    let clean = host(Settled::default()).stop().await.expect("a clean stop");
    assert!(clean.clean);
    let incomplete = host(Settled {
        failed: vec!["storage"],
        missed: vec![],
    })
    .stop()
    .await
    .expect_err("an incomplete outcome cannot be clean");
    assert_eq!(incomplete.code, ErrorCode::General);
    assert_eq!(incomplete.execution, Execution::Unknown);
    assert!(incomplete.message.contains("storage"));
}
