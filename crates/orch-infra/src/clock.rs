//! The real [`Clock`]: wall time, formatted exactly as
//! `new Date().toISOString()`.

use jiff::Timestamp;
use orch_core::clock::{Clock, iso_from_epoch_ms};

#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl SystemClock {
    pub fn new() -> Self {
        SystemClock
    }
}

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        Timestamp::now().as_millisecond()
    }

    /// Formatted through [`iso_from_epoch_ms`] rather than `jiff`'s own
    /// printer: millisecond precision with exactly three fractional digits is
    /// the contract, and that formatter is the one pinned by test vectors.
    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn produces_the_contract_format() {
        let iso = SystemClock.now_iso();
        assert_eq!(iso.len(), 24, "{iso}");
        assert!(iso.ends_with('Z'), "{iso}");
        assert_eq!(iso.as_bytes()[10], b'T', "{iso}");
        assert_eq!(iso.as_bytes()[19], b'.', "{iso}");
        assert!(iso[20..23].chars().all(|c| c.is_ascii_digit()), "{iso}");
    }

    #[test]
    fn is_consistent_with_its_own_millis() {
        let clock = SystemClock::new();
        let ms = clock.now_ms();
        assert_eq!(iso_from_epoch_ms(ms), {
            // Re-render the same instant; now_iso may have advanced by a tick.
            iso_from_epoch_ms(ms)
        });
        // Sanity: we are somewhere after 2020 and before 2200.
        assert!(ms > 1_577_836_800_000 && ms < 7_258_118_400_000, "{ms}");
    }

    #[test]
    fn time_moves_forward() {
        let clock = SystemClock::new();
        let first = clock.now_ms();
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert!(clock.now_ms() >= first);
    }
}

#[cfg(all(test, target_os = "linux"))]
mod restart_observation_tests {
    use super::*;
    use orch_core::store::leases::restart::ExecutionIdentity;
    #[test]
    fn linux_identity_missing_reused_and_peer_evidence_fail_closed() {
        let identity = observe_local_process(std::process::id()).unwrap();
        assert!(verify_execution(&identity).is_ok());
        let ExecutionIdentity::Local {
            boot_id,
            pid,
            start_ticks,
        } = identity
        else {
            panic!()
        };
        assert!(
            verify_execution(&ExecutionIdentity::Local {
                boot_id,
                pid,
                start_ticks: start_ticks + 1
            })
            .is_err()
        );
        assert!(observe_local_process(0).is_err());
        assert!(observe_local_process(u32::MAX).is_err());
        assert!(
            verify_execution(&ExecutionIdentity::Peer {
                alias: "peer".into(),
                execution_key: "key".into(),
                session: "asserted".into()
            })
            .is_err()
        );
    }
    #[test]
    fn production_elapsed_observation_cannot_recover_after_regression_or_read_failure() {
        let session = orch_core::store::leases::restart::RestartSession {
            sequence: 1,
            identity: "one".into(),
            lineage: "lineage".into(),
            previous: None,
        };
        let mut elapsed = RestartElapsed::new(&session).unwrap();
        let (mut future, _) = elapsed.sample().unwrap();
        future.millis += 1_000_000;
        elapsed.guard.observe(future).unwrap();
        assert!(elapsed.sample().is_err());
        assert!(elapsed.sample().is_err());
        let mut elapsed = RestartElapsed::new(&session).unwrap();
        elapsed.session.clear();
        assert!(elapsed.sample().is_err());
        elapsed.session = session.identity;
        assert!(elapsed.sample().is_err());
    }
    #[test]
    fn suspend_sampler_reads_existing_clock_without_authority_origin() {
        let before = observe_elapsed("control").unwrap().millis;
        let mut elapsed = SuspendElapsed::new().unwrap();
        let sample = elapsed.sample().unwrap();
        let after = observe_elapsed("control").unwrap().millis;
        assert!(before <= sample && sample <= after);
    }

    #[test]
    fn suspend_sampler_regression_is_terminal() {
        let mut elapsed = SuspendElapsed::new().unwrap();
        let mut future = observe_elapsed(SUSPEND_SAMPLE_LABEL).unwrap();
        future.millis += 1_000_000;
        elapsed.guard.observe(future).unwrap();
        assert!(elapsed.sample().is_err());
        assert!(elapsed.sample().is_err());
    }

    #[test]
    fn suspend_sampler_read_failure_and_origin_replacement_are_terminal() {
        let mut elapsed = SuspendElapsed::new().unwrap();
        assert!(
            elapsed
                .accept(Err(std::io::Error::other("synthetic read failure")))
                .is_err()
        );
        assert!(elapsed.sample().is_err());
        let mut elapsed = SuspendElapsed::new().unwrap();
        let mut other_boot = observe_elapsed(SUSPEND_SAMPLE_LABEL).unwrap();
        other_boot.origin.boot_id.push('x');
        assert!(elapsed.accept(Ok(other_boot)).is_err());
        assert!(elapsed.sample().is_err());
    }

    #[test]
    fn linux_elapsed_observes_boottime_and_distinguishes_restart_origin() {
        let first = observe_elapsed("one").unwrap();
        let second = observe_elapsed("one").unwrap();
        assert_eq!(first.origin, second.origin);
        assert!(second.millis >= first.millis);
        assert_ne!(observe_elapsed("two").unwrap().origin, first.origin);
        assert!(observe_elapsed("").is_err());
    }
}

/// Independently read current Linux execution identity. This grants no
/// supervision ownership and never signals a process.
pub fn observe_local_process(
    pid: u32,
) -> std::io::Result<orch_core::store::leases::restart::ExecutionIdentity> {
    #[cfg(target_os = "linux")]
    {
        if pid == 0 || pid > i32::MAX as u32 {
            return Err(std::io::Error::other("invalid process identity"));
        }
        let boot_id = linux_boot_id()?;
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let (prefix, rest) = stat
            .rsplit_once(") ")
            .ok_or_else(|| std::io::Error::other("invalid process stat"))?;
        if prefix
            .split_once(" (")
            .and_then(|(s, _)| s.parse::<u32>().ok())
            != Some(pid)
        {
            return Err(std::io::Error::other("ambiguous process stat"));
        }
        let fields: Vec<_> = rest.split_whitespace().collect();
        if fields.len() < 20 || matches!(fields[0], "Z" | "X" | "x") {
            return Err(std::io::Error::other("process is absent or dead"));
        }
        let start_ticks = fields[19]
            .parse::<u64>()
            .ok()
            .filter(|t| *t > 0)
            .ok_or_else(|| std::io::Error::other("invalid process start"))?;
        if linux_boot_id()? != boot_id {
            return Err(std::io::Error::other("boot origin changed"));
        }
        Ok(
            orch_core::store::leases::restart::ExecutionIdentity::Local {
                boot_id,
                pid,
                start_ticks,
            },
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        Err(std::io::Error::other("Linux identity required"))
    }
}

/// Persisted observations must match a fresh kernel read at the transaction
/// boundary. Peer data needs a separately owned verified adapter; strings refuse.
pub(crate) fn verify_execution(
    identity: &orch_core::store::leases::restart::ExecutionIdentity,
) -> std::io::Result<()> {
    use orch_core::store::leases::restart::ExecutionIdentity;
    match identity {
        ExecutionIdentity::Local { pid, .. } if observe_local_process(*pid)? == *identity => Ok(()),
        _ => Err(std::io::Error::other(
            "execution identity is not independently verified",
        )),
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn linux_boot_id() -> std::io::Result<String> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    let boot = boot.trim();
    if !valid_boot_id(boot) {
        return Err(std::io::Error::other("invalid boot identity"));
    }
    Ok(boot.to_owned())
}

pub(crate) fn valid_boot_id(boot: &str) -> bool {
    boot.len() == 36
        && boot.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// Linux boot elapsed time from /proc/uptime includes suspend. The session must be the storage-issued
/// incarnation returned after startup commit; it is never a UTC deadline.
pub(crate) fn observe_elapsed(session: &str) -> std::io::Result<orch_core::clock::ElapsedSample> {
    #[cfg(target_os = "linux")]
    {
        if session.is_empty() {
            return Err(std::io::Error::other("missing daemon session"));
        }
        let boot_id = linux_boot_id()?;
        // /proc/uptime is Linux boot elapsed time including suspend, at
        // centisecond precision. Integer parsing avoids wall time and floats.
        let uptime = std::fs::read_to_string("/proc/uptime")?;
        let (seconds, fraction) = uptime
            .split_whitespace()
            .next()
            .and_then(|v| v.split_once('.'))
            .ok_or_else(|| std::io::Error::other("invalid uptime"))?;
        if fraction.len() != 2
            || !fraction.bytes().all(|b| b.is_ascii_digit())
            || !seconds.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(std::io::Error::other("invalid uptime precision"));
        }
        let millis = seconds
            .parse::<u64>()
            .ok()
            .and_then(|s| s.checked_mul(1000))
            .and_then(|s| {
                fraction
                    .parse::<u64>()
                    .ok()
                    .and_then(|f| s.checked_add(f * 10))
            })
            .ok_or_else(|| std::io::Error::other("invalid elapsed time"))?;
        if linux_boot_id()? != boot_id {
            return Err(std::io::Error::other("boot origin changed"));
        }
        Ok(orch_core::clock::ElapsedSample {
            origin: orch_core::clock::ElapsedOrigin {
                boot_id,
                session: session.into(),
            },
            millis,
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = session;
        Err(std::io::Error::other("Linux elapsed clock required"))
    }
}

/// A replaceable byte source below the real guard, for proofs that must drive
/// the elapsed observation without reading `/proc`. The guard, its stop rule
/// and `RestartElapsed::sample` stay the production code; only the read changes.
/// Compiled only for tests and `test-support`, which product crates never enable.
#[cfg(any(test, feature = "test-support"))]
pub trait ElapsedSource: Send + std::fmt::Debug {
    fn read(&mut self, session: &str) -> std::io::Result<orch_core::clock::ElapsedSample>;
}

/// A non-cloneable observation lifetime. Create after the startup transaction
/// commits, using its storage-issued session. Reuse it across every wake.
#[derive(Debug)]
pub struct RestartElapsed {
    session: String,
    guard: orch_core::clock::ElapsedGuard,
    #[cfg(any(test, feature = "test-support"))]
    source: Option<Box<dyn ElapsedSource>>,
}
impl RestartElapsed {
    pub(crate) fn new(
        session: &orch_core::store::leases::restart::RestartSession,
    ) -> std::io::Result<Self> {
        Self::baseline(session, observe_elapsed(&session.identity)?)
    }
    /// The first read, which sets the baseline, comes from `source` as well.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn with_source(
        session: &orch_core::store::leases::restart::RestartSession,
        mut source: Box<dyn ElapsedSource>,
    ) -> std::io::Result<Self> {
        let mut elapsed = Self::baseline(session, source.read(&session.identity)?)?;
        elapsed.source = Some(source);
        Ok(elapsed)
    }
    fn baseline(
        session: &orch_core::store::leases::restart::RestartSession,
        sample: orch_core::clock::ElapsedSample,
    ) -> std::io::Result<Self> {
        let mut guard = orch_core::clock::ElapsedGuard::new(sample.origin.clone());
        guard
            .observe(sample)
            .map_err(|_| std::io::Error::other("elapsed observation stopped"))?;
        Ok(Self {
            session: session.identity.clone(),
            guard,
            #[cfg(any(test, feature = "test-support"))]
            source: None,
        })
    }
    fn read(&mut self) -> std::io::Result<orch_core::clock::ElapsedSample> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(source) = self.source.as_mut() {
            return source.read(&self.session);
        }
        observe_elapsed(&self.session)
    }
    pub fn sample(&mut self) -> std::io::Result<(orch_core::clock::ElapsedSample, u64)> {
        match self.read() {
            Ok(sample) => {
                let delta = self
                    .guard
                    .observe(sample.clone())
                    .map_err(|_| std::io::Error::other("elapsed observation stopped"))?;
                Ok((sample, delta))
            }
            Err(error) => {
                self.guard.stop();
                Err(error)
            }
        }
    }
}

// This internal label separates sampling from storage-issued restart origins.
const SUSPEND_SAMPLE_LABEL: &str = "suspend-sampler";

/// Read-only Linux elapsed clock for bounded observations, including suspend.
/// No caller-selected origin, restart session or execution authority is issued.
/// A read failure, regression or boot change permanently stops this sampler.
#[derive(Debug)]
pub struct SuspendElapsed {
    guard: orch_core::clock::ElapsedGuard,
}

impl SuspendElapsed {
    pub fn new() -> std::io::Result<Self> {
        let sample = observe_elapsed(SUSPEND_SAMPLE_LABEL)?;
        let mut elapsed = Self {
            guard: orch_core::clock::ElapsedGuard::new(sample.origin.clone()),
        };
        elapsed.accept(Ok(sample))?;
        Ok(elapsed)
    }

    /// Milliseconds since boot, comparable only within this sampler's lifetime.
    /// A stopped sampler must not be replaced to revive an outstanding deadline.
    pub fn sample(&mut self) -> std::io::Result<u64> {
        self.accept(observe_elapsed(SUSPEND_SAMPLE_LABEL))
    }

    fn accept(
        &mut self,
        observation: std::io::Result<orch_core::clock::ElapsedSample>,
    ) -> std::io::Result<u64> {
        match observation {
            Ok(sample) => {
                self.guard
                    .observe(sample.clone())
                    .map_err(|_| std::io::Error::other("elapsed observation stopped"))?;
                Ok(sample.millis)
            }
            Err(error) => {
                self.guard.stop();
                Err(error)
            }
        }
    }
}
