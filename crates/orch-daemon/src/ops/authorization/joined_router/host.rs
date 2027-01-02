//! The daemon's side of the joined session front, **inactive** until activation
//! (plan T24): what every connection shares, the owner record made for each one
//! from the uid the kernel reported, and the [`Host`] that composition feeds.
//! Nothing here opens a runtime, binds a socket or gives out work.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::ids::IdGenerator;
use orch_core::storage::GlobalConfigStore;
use orch_core::store::attention::DiskSubject;
use orch_core::store::{Caller, Principal, StoreError};
use orch_domain::doctor::{CheckStatus as ProbeStatus, DoctorReport as ProbeReport};
use orch_engine::NativeReadError;
use orch_engine::container::OperationBoundary;
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::joined_controls::{Answer, SetRefusal, Setting};
use orch_engine::peer_facade::{RegistrationNote, RegistryEdit, RemoveAnswer};
use orch_infra::models::DiscoveryRuntime;
use orch_infra::process::gate::SpawnWork;
use orch_infra::storage::global_config::FileGlobalConfigStore;
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::args::DispatchSetArgs;
use orch_proto::ops::results::{
    CheckStatus, DaemonStatus, DispatchState, DoctorCheck, DoctorReport, StopOutcome,
};

use super::super::joined_changes::staging::StagingChanges;
use super::super::session::{Authenticated, Served};
use super::requests;
use super::runtime::HandleRuntime;
use super::{DiskSample, Host, LogAuthority, Runtime, unavailable};
use crate::hub::Hub;
use crate::ops::Observations;
use crate::ops::state_projection::DaemonProcess;
use crate::session::intake::StopAdmission;
use crate::session::{JoinedConnection, JoinedSessions};

/// The longest one `doctor.run` waits for the composed probes. Each probe has
/// its own timeout and they run one after another; this bounds their sum.
const DOCTOR_DEADLINE: Duration = Duration::from_secs(60);

/// One run of the composed doctor probes. Dropping it must end the run.
pub(crate) type ProbeRun = Pin<Box<dyn Future<Output = ProbeReport> + Send>>;

/// One measurement of a filesystem, on its way.
type Measurement = Pin<Box<dyn Future<Output = Result<FilesystemSpace, StoreError>> + Send>>;

/// The runtime's removal of one registry alias. It must not keep the runtime
/// alive, so it holds no more than a way to reach it.
pub(crate) type PeerRemoval = Arc<
    dyn Fn(
            Caller,
            String,
            bool,
            RegistryEdit,
        ) -> Pin<Box<dyn Future<Output = Result<RemoveAnswer, NativeReadError>> + Send>>
        + Send
        + Sync,
>;

/// Host-global preferences store. Production binds one concrete
/// [`FileGlobalConfigStore`] so host reads and locked host writes share the
/// exact same resolved file and adjacent sidecar lock.
pub(crate) enum HostGlobalConfig {
    File(FileGlobalConfigStore),
    #[cfg(test)]
    ReadOnlyDouble(Arc<dyn GlobalConfigStore>),
}

impl From<FileGlobalConfigStore> for HostGlobalConfig {
    fn from(store: FileGlobalConfigStore) -> Self {
        Self::File(store)
    }
}

impl From<Arc<FileGlobalConfigStore>> for HostGlobalConfig {
    fn from(store: Arc<FileGlobalConfigStore>) -> Self {
        Self::File((*store).clone())
    }
}

/// The switch authority of the same weak runtime used for joined reads.
#[async_trait::async_trait]
pub(crate) trait DispatchRequests: Send + Sync {
    async fn set_dispatch(
        &self,
        caller: &Caller,
        setting: Setting,
    ) -> Result<Result<(Answer, Option<StoreError>), SetRefusal>, NativeReadError>;

    fn saved_dispatch(
        &self,
        caller: Caller,
    ) -> Pin<Box<dyn Future<Output = Result<Option<bool>, NativeReadError>> + Send>>;
}

/// What composition owns and the host only asks for.
pub(crate) struct HostFacts {
    /// Registry snapshots rooted at the project the joined front serves.
    pub(crate) remote_files: FileRemoteStore,
    /// The daemon as it was composed. The session counts are overlaid.
    pub(crate) status: DaemonStatus,
    pub(crate) global_config: HostGlobalConfig,
    /// Trusted startup discovery runtime built from the sanitized start-time
    /// environment snapshot, never derived from the live process environment.
    pub(crate) discovery: Arc<dyn DiscoveryRuntime>,
    /// Spawn custody sealed synchronously when Stop is admitted.
    pub(crate) discovery_work: Arc<SpawnWork>,
    pub(crate) probes: Box<dyn Fn() -> ProbeRun + Send + Sync>,
    pub(crate) disk: Arc<dyn Fn(DiskSubject) -> Measurement + Send + Sync>,
    pub(crate) task_ids: Arc<dyn IdGenerator>,
    pub(crate) peer_removal: PeerRemoval,
    /// Each call makes the note of one added peer.
    pub(crate) peer_registration: Arc<dyn Fn() -> RegistrationNote + Send + Sync>,
    /// The same weak handle used by the router's runtime adapter.
    pub(crate) requests: Option<Arc<dyn DispatchRequests>>,
    /// The latch shared with this start's intake and shutdown driver.
    pub(crate) stop: Arc<dyn StopAdmission>,
}

/// The production [`Host`].
pub(super) struct JoinedHost {
    facts: HostFacts,
    clock: Arc<dyn Clock>,
    staging: Arc<StagingChanges>,
    sessions: AtomicU32,
    busy_rejections: AtomicU64,
}

impl JoinedHost {
    pub(super) fn new(facts: HostFacts, clock: Arc<dyn Clock>) -> Self {
        Self {
            facts,
            clock,
            staging: Arc::default(),
            sessions: AtomicU32::new(0),
            busy_rejections: AtomicU64::new(0),
        }
    }

    pub(super) fn update_session_counts(&self, sessions: u32, busy_rejections: u64) {
        self.sessions.store(sessions, Ordering::SeqCst);
        self.busy_rejections
            .store(busy_rejections, Ordering::SeqCst);
    }
}

impl Host for JoinedHost {
    fn remote_files(&self) -> FileRemoteStore {
        self.facts.remote_files.clone()
    }

    fn process(&self) -> DaemonProcess {
        DaemonProcess {
            pid: self.facts.status.pid,
            started_at: self.facts.status.started_at.clone(),
        }
    }

    fn status(&self) -> DaemonStatus {
        DaemonStatus {
            sessions: self.sessions.load(Ordering::SeqCst),
            busy_rejections: self.busy_rejections.load(Ordering::SeqCst),
            ..self.facts.status.clone()
        }
    }

    async fn global_config(&self) -> orch_core::Result<orch_domain::GlobalConfig> {
        match &self.facts.global_config {
            HostGlobalConfig::File(store) => store.read().await,
            #[cfg(test)]
            HostGlobalConfig::ReadOnlyDouble(store) => store.read().await,
        }
    }

    fn global_config_store(&self) -> Result<FileGlobalConfigStore, ErrorBody> {
        if self.facts.discovery_work.is_sealed() {
            return Err(ErrorBody::new(
                ErrorCode::ShuttingDown,
                "daemon is shutting down",
                Execution::NotExecuted,
            ));
        }
        match &self.facts.global_config {
            HostGlobalConfig::File(store) => Ok(store.clone()),
            #[cfg(test)]
            HostGlobalConfig::ReadOnlyDouble(_) => Err(ErrorBody::new(
                ErrorCode::General,
                "host global configuration store is read-only",
                Execution::NotExecuted,
            )),
        }
    }

    fn discovery(&self) -> Result<Arc<dyn DiscoveryRuntime>, ErrorBody> {
        if self.facts.discovery_work.is_sealed() {
            return Err(ErrorBody::new(
                ErrorCode::ShuttingDown,
                "daemon is shutting down",
                Execution::NotExecuted,
            ));
        }
        Ok(Arc::clone(&self.facts.discovery))
    }

    fn discovery_work(&self) -> Option<Arc<SpawnWork>> {
        Some(Arc::clone(&self.facts.discovery_work))
    }

    async fn doctor(&self) -> Result<DoctorReport, ErrorBody> {
        tokio::time::timeout(DOCTOR_DEADLINE, (self.facts.probes)())
            .await
            .map(wire_report)
            .map_err(|_| {
                let limit = DOCTOR_DEADLINE.as_secs();
                unavailable(
                    "doctor.run",
                    &format!("the probes did not finish within {limit} s"),
                )
            })
    }

    fn disk_sampler(&self) -> impl FnMut(DiskSubject) -> DiskSample + Send + 'static {
        let disk = Arc::clone(&self.facts.disk);
        move |subject| disk(subject)
    }

    fn remote_registry(&self) -> FileRemoteStore {
        FileRemoteStore::new(Paths::new(self.facts.status.project_root.as_path()))
    }

    fn registration_note(&self) -> RegistrationNote {
        (self.facts.peer_registration)()
    }

    fn remove_remote(
        &self,
        caller: Caller,
        alias: String,
        assume_stopped: bool,
        edit: RegistryEdit,
    ) -> impl Future<Output = Result<RemoveAnswer, NativeReadError>> + Send {
        (self.facts.peer_removal)(caller, alias, assume_stopped, edit)
    }

    fn task_ids(&self) -> Arc<dyn IdGenerator> {
        Arc::clone(&self.facts.task_ids)
    }

    fn staging(&self) -> Arc<StagingChanges> {
        Arc::clone(&self.staging)
    }

    async fn set_dispatch(
        &self,
        caller: &Caller,
        setting: &DispatchSetArgs,
    ) -> Result<DispatchState, ErrorBody> {
        switch::run(self, caller, setting).await
    }

    async fn stop(&self) -> Result<StopOutcome, ErrorBody> {
        stop::run(self).await
    }

    fn log_authority(&self, _authenticated: &Authenticated, _served: &Served<'_>) -> LogAuthority {
        // The bound record is still available. Live lease lookup remains held
        // for P6. Never copy an admission-time lease into a live sample.
        LogAuthority {
            lease: None,
            authenticated: true,
            now_ms: self.clock.now_ms(),
        }
    }
}

fn wire_report(report: ProbeReport) -> DoctorReport {
    DoctorReport {
        checks: report
            .checks
            .into_iter()
            .map(|check| DoctorCheck {
                name: check.name,
                status: match check.status {
                    ProbeStatus::Ok => CheckStatus::Ok,
                    ProbeStatus::Fail => CheckStatus::Fail,
                    ProbeStatus::Skip => CheckStatus::Skip,
                },
                detail: check.detail,
            })
            .collect(),
        adapters_ready: report.adapters_ready as u64,
        adapters_total: report.adapters_total as u64,
    }
}

/// What the connections of one daemon share.
pub(super) struct Front<R, H> {
    /// The project the runtime serves.
    pub(super) project: String,
    pub(super) runtime: Arc<R>,
    pub(super) last_tick: Option<requests::LastTick>,
    pub(super) host: Arc<H>,
    pub(super) hub: Arc<Hub>,
    pub(super) observations: Arc<Mutex<Observations>>,
    pub(super) next_subscription: Arc<AtomicU64>,
    pub(super) instance: String,
    pub(super) boundary: Arc<OperationBoundary>,
    pub(super) clock: Arc<dyn Clock>,
}

/// The record of a connection whose peer the kernel reports as `uid`: the
/// project's owner. No request has a part in it.
pub(super) fn owner_record<R, H>(front: &Front<R, H>, uid: u32) -> requests::Daemon<R, H> {
    requests::Daemon {
        project: front.project.clone(),
        caller: Caller {
            project: front.project.clone(),
            principal: Principal::Owner {
                identity: format!("uid:{uid}"),
            },
        },
        runtime: Arc::clone(&front.runtime),
        last_tick: front.last_tick.clone(),
        host: Arc::clone(&front.host),
        hub: Arc::clone(&front.hub),
        observations: Arc::clone(&front.observations),
        next_subscription: Arc::clone(&front.next_subscription),
        instance: front.instance.clone(),
        boundary: Arc::clone(&front.boundary),
        clock: Arc::clone(&front.clock),
    }
}

/// Serve one admitted connection to its end.
pub(super) async fn serve_owner<R, H>(
    front: &Front<R, H>,
    connection: JoinedConnection,
) -> Result<(), ErrorBody>
where
    R: Runtime + Send + 'static,
    H: Host + Send + 'static,
{
    let JoinedConnection {
        reader,
        write,
        session,
        peer,
        uid,
        drain,
    } = connection;
    let daemon = owner_record(front, uid);
    requests::serve(reader, write, session, peer, drain, &daemon).await
}

impl JoinedSessions for Front<HandleRuntime, JoinedHost> {
    fn serve(
        &self,
        connection: JoinedConnection,
    ) -> Pin<Box<dyn Future<Output = Result<(), ErrorBody>> + Send + '_>> {
        Box::pin(serve_owner(self, connection))
    }

    fn session_counts(&self, sessions: u32, busy_rejections: u64) {
        self.host.update_session_counts(sessions, busy_rejections);
    }
}

mod stop;
mod switch;

#[cfg(test)]
pub(super) mod tests;

#[cfg(test)]
mod dispatch_tests {
    use orch_engine::joined_controls::{Cause, Certainty, Sample};
    use orch_proto::ops::args::DispatchSwitch;

    use super::*;
    use crate::ops::authorization::fixture_facts;

    struct FailedSave(Caller);

    #[async_trait::async_trait]
    impl DispatchRequests for FailedSave {
        async fn set_dispatch(
            &self,
            caller: &Caller,
            setting: Setting,
        ) -> Result<Result<(Answer, Option<StoreError>), SetRefusal>, NativeReadError> {
            if caller != &self.0 {
                return Err(NativeReadError::NotPermitted);
            }
            assert_eq!(setting, Setting::Off);
            Ok(Ok((
                Answer {
                    number: 1,
                    cause: Cause::OwnEnd,
                    certainty: Certainty::NotExecuted,
                    sample: Sample {
                        dispatch_on: false,
                        batch_active: false,
                    },
                    final_off: true,
                },
                Some(StoreError::CounterExhausted),
            )))
        }

        fn saved_dispatch(
            &self,
            caller: Caller,
        ) -> Pin<Box<dyn Future<Output = Result<Option<bool>, NativeReadError>> + Send>> {
            let result = if caller == self.0 {
                Ok(Some(true))
            } else {
                Err(NativeReadError::NotPermitted)
            };
            Box::pin(std::future::ready(result))
        }
    }

    #[tokio::test]
    async fn the_switch_delegate_preserves_refusal_and_the_failed_save() {
        let root = tempfile::tempdir().expect("a new invented project");
        let caller = Caller {
            project: root.path().to_str().expect("an invented UTF-8 path").into(),
            principal: Principal::Owner {
                identity: "uid:1234".into(),
            },
        };
        let mut facts = fixture_facts(
            root.path(),
            Box::new(|| Box::pin(std::future::pending())),
            Arc::new(crate::composition::StopControl::new()),
        );
        facts.requests = Some(Arc::new(FailedSave(caller.clone())));
        let host = JoinedHost::new(facts, Arc::new(orch_infra::clock::SystemClock));
        let setting = DispatchSetArgs {
            dispatch: DispatchSwitch::Off,
        };
        let other = Caller {
            principal: Principal::Owner {
                identity: "uid:4321".into(),
            },
            ..caller.clone()
        };

        assert_eq!(
            host.set_dispatch(&other, &setting)
                .await
                .expect_err("the delegate refuses the other caller"),
            crate::ops::authorization::refusal()
        );
        let error = host
            .set_dispatch(&caller, &setting)
            .await
            .expect_err("the save is definitively refused");
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::General, Execution::NotExecuted)
        );
        assert_eq!(
            error.message.as_str(),
            "Automatic starts are paused in this daemon only. The saved setting could not be changed."
        );
        assert_eq!(
            host.facts
                .requests
                .as_deref()
                .expect("the switch is bound to the fixture")
                .saved_dispatch(caller)
                .await
                .expect("read the saved setting"),
            Some(true)
        );
    }
}
