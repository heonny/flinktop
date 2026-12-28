//! Findings from a job's exception history.

use super::{Finding, Severity};
use crate::api::{ExceptionEntry, Exceptions, JobDetail};

/// Older failures of a job that runs again are left to the Exceptions section.
const RECENT_MS: i64 = 60 * 60 * 1000;

/// This many failures within `REPEATING_WITHIN_MS` mean that restarting does not help.
/// Flink's default exponential delay waits at most 1 minute between restarts, so a job
/// that keeps failing gets there quickly.
const REPEATING_COUNT: usize = 3;
const REPEATING_WITHIN_MS: i64 = 15 * 60 * 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureCause {
    HeapSpace,
    Metaspace,
    DirectMemory,
    ThreadLimit,
    NetworkBuffers,
    CheckpointFailures,
    NoSlots,
    TaskManagerLost,
    ExternalSystem,
    Other,
}

/// The first match wins, so a specific cause comes before the losses it leads to: a
/// TaskManager that runs out of heap also drops its connections. Texts are lower case.
const CAUSE_TEXTS: [(FailureCause, &[&str]); 9] = [
    (
        FailureCause::HeapSpace,
        &[
            "outofmemoryerror: java heap space",
            "outofmemoryerror: gc overhead limit exceeded",
        ],
    ),
    (FailureCause::Metaspace, &["outofmemoryerror: metaspace"]),
    (
        FailureCause::DirectMemory,
        // "Direct buffer memory" up to JDK 16 or so, "Cannot reserve N bytes of direct
        // buffer memory" after it, and Netty's own error.
        &["direct buffer memory", "outofdirectmemoryerror"],
    ),
    (
        FailureCause::ThreadLimit,
        &[
            "unable to create native thread",
            "unable to create new native thread",
        ],
    ),
    (
        FailureCause::NetworkBuffers,
        &["insufficient number of network buffers"],
    ),
    (
        FailureCause::CheckpointFailures,
        &["exceeded checkpoint tolerable failure threshold"],
    ),
    (FailureCause::NoSlots, &["noresourceavailableexception"]),
    (
        FailureCause::TaskManagerLost,
        &[
            "heartbeat of taskmanager with id",
            "is no longer reachable",
            "remote task manager was lost",
            "remote task manager has been lost",
            "connection unexpectedly closed by remote task manager",
        ],
    ),
    (
        FailureCause::ExternalSystem,
        &[
            "java.net.connectexception",
            "java.net.sockettimeoutexception",
            "java.net.unknownhostexception",
            "java.net.noroutetohostexception",
        ],
    ),
];

impl FailureCause {
    /// Running out of memory or failing on a record says nothing about the machine: Flink
    /// tends to put a restarted task back on the same TaskManager.
    fn can_be_the_machine(self) -> bool {
        matches!(
            self,
            Self::TaskManagerLost | Self::ExternalSystem | Self::ThreadLimit
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Failure {
    pub cause: FailureCause,
    /// Failures with this cause in the last hour, as far back as Flink keeps them.
    pub count: usize,
    pub repeating: bool,
    /// The job is down because of this one, not just after it.
    pub job_is_down: bool,
    pub age_ms: i64,
    /// When the latest happened, epoch millis.
    pub at: i64,
    /// The innermost exception of the latest failure.
    pub root: String,
    pub task: Option<String>,
    pub endpoint: Option<String>,
    pub taskmanager: Option<String>,
    /// Every one of several failures hit the same TaskManager although there are others,
    /// and the cause is one a bad machine can have.
    pub suspect_machine: bool,
}

impl Failure {
    pub fn severity(&self) -> Severity {
        if self.job_is_down || self.repeating {
            Severity::Critical
        } else {
            Severity::Warning
        }
    }
}

fn cause_rank(lower_case: &str) -> Option<usize> {
    CAUSE_TEXTS
        .iter()
        .position(|(_, needles)| needles.iter().any(|needle| lower_case.contains(needle)))
}

pub fn known_cause(lower_case: &str) -> Option<FailureCause> {
    cause_rank(lower_case).map(|rank| CAUSE_TEXTS[rank].0)
}

/// Failures of one incident arrive in any order, so the telling one may be among the
/// concurrent ones.
pub fn cause_of(entry: &ExceptionEntry) -> FailureCause {
    let rank = |entry: &ExceptionEntry| {
        let text = format!("{}\n{}", entry.exception_name, entry.stacktrace).to_lowercase();
        cause_rank(&text)
    };
    std::iter::once(entry)
        .chain(&entry.concurrent_exceptions)
        .filter_map(rank)
        .min()
        .map_or(FailureCause::Other, |rank| CAUSE_TEXTS[rank].0)
}

fn root_line(entry: &ExceptionEntry) -> &str {
    entry
        .stacktrace
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("Caused by: "))
        .next_back()
        .unwrap_or_else(|| entry.summary())
}

/// One finding per cause, the latest failure's first.
pub fn findings(detail: &JobDetail, exceptions: &Exceptions, taskmanagers: u32) -> Vec<Finding> {
    let entries = &exceptions.history.entries;
    let Some(newest) = entries.first() else {
        return Vec::new();
    };
    // The JobManager's clock, since the exceptions carry its time as well. A failed job
    // stays failed however long ago that was, so it counts from its last failure.
    let has_failed = detail.state == "FAILED";
    let now = if has_failed {
        newest.timestamp
    } else {
        detail.now.max(newest.timestamp)
    };
    let recent: Vec<(FailureCause, &ExceptionEntry)> = entries
        .iter()
        .filter(|entry| now - entry.timestamp <= RECENT_MS)
        .map(|entry| (cause_of(entry), entry))
        .collect();

    let mut found: Vec<Failure> = Vec::new();
    for (index, &(cause, latest)) in recent.iter().enumerate() {
        if found.iter().any(|failure| failure.cause == cause) {
            continue;
        }
        let same: Vec<&ExceptionEntry> = recent
            .iter()
            .filter(|(other, _)| *other == cause)
            .map(|(_, entry)| *entry)
            .collect();
        let within_window = same
            .iter()
            .filter(|entry| now - entry.timestamp <= REPEATING_WITHIN_MS)
            .count();
        found.push(Failure {
            cause,
            count: same.len(),
            // A job that has failed for good is not restarted any more.
            repeating: !has_failed && within_window >= REPEATING_COUNT,
            job_is_down: index == 0 && detail.state != "RUNNING",
            age_ms: detail.now.max(now) - latest.timestamp,
            at: latest.timestamp,
            root: root_line(latest).to_owned(),
            task: latest.task_name.clone(),
            endpoint: latest.endpoint.clone(),
            taskmanager: latest.task_manager_id.clone(),
            suspect_machine: cause.can_be_the_machine()
                && taskmanagers > 1
                && same.len() > 1
                && latest.endpoint.is_some()
                && same.iter().all(|entry| entry.endpoint == latest.endpoint),
        });
    }
    found.into_iter().map(Finding::Failure).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::ExceptionHistory;

    const MINUTE: i64 = 60_000;
    const NOW: i64 = 1_000 * MINUTE;

    fn failure(minutes_ago: i64, stacktrace: &str) -> ExceptionEntry {
        ExceptionEntry {
            stacktrace: stacktrace.into(),
            timestamp: NOW - minutes_ago * MINUTE,
            task_name: Some("Map (1/2)".into()),
            endpoint: Some("tm1:1".into()),
            ..ExceptionEntry::default()
        }
    }

    fn diagnose(state: &str, entries: Vec<ExceptionEntry>) -> Vec<Failure> {
        let detail = JobDetail {
            state: state.into(),
            now: NOW,
            ..JobDetail::default()
        };
        let exceptions = Exceptions {
            history: ExceptionHistory {
                entries,
                truncated: false,
            },
        };
        findings(&detail, &exceptions, 2)
            .into_iter()
            .map(|finding| match finding {
                Finding::Failure(failure) => failure,
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    #[test]
    fn recognizes_each_cause() {
        use FailureCause::*;
        for (text, cause) in [
            (
                "x.RemoteTransportException: Connecting to remote task manager 'tm' has failed. \
                 This might indicate that the remote task manager has been lost.\n\
                 Caused by: java.net.ConnectException: Connection refused",
                TaskManagerLost,
            ),
            ("java.lang.OutOfMemoryError: Java heap space", HeapSpace),
            (
                "java.lang.OutOfMemoryError: GC overhead limit exceeded",
                HeapSpace,
            ),
            (
                "java.lang.OutOfMemoryError: Metaspace. The metaspace out-of-memory error has occurred.",
                Metaspace,
            ),
            (
                "java.lang.OutOfMemoryError: Direct buffer memory",
                DirectMemory,
            ),
            (
                "java.lang.OutOfMemoryError: Cannot reserve 4096 bytes of direct buffer memory (allocated: 1, limit: 2)",
                DirectMemory,
            ),
            (
                "java.lang.OutOfMemoryError: unable to create native thread: possibly out of memory",
                ThreadLimit,
            ),
            (
                "java.io.IOException: Insufficient number of network buffers: required 9",
                NetworkBuffers,
            ),
            (
                "org.apache.flink.util.FlinkRuntimeException: Exceeded checkpoint tolerable failure threshold.",
                CheckpointFailures,
            ),
            (
                "x.NoResourceAvailableException: Could not acquire the minimum required resources.",
                NoSlots,
            ),
            (
                "java.util.concurrent.TimeoutException: Heartbeat of TaskManager with id tm timed out.",
                TaskManagerLost,
            ),
            (
                "java.io.IOException: x\nCaused by: java.net.ConnectException: Connection refused",
                ExternalSystem,
            ),
            (
                "java.lang.NumberFormatException: For input string: \"a\"",
                Other,
            ),
        ] {
            assert_eq!(cause_of(&failure(0, text)), cause, "{text}");
        }
    }

    #[test]
    fn prefers_the_cause_over_the_loss_it_led_to() {
        let mut lost = failure(0, "java.lang.Exception: something else");
        lost.concurrent_exceptions = vec![failure(0, "java.lang.OutOfMemoryError: Metaspace")];
        assert_eq!(cause_of(&lost), FailureCause::Metaspace);

        lost.stacktrace = "x: the remote task manager was lost".into();
        assert_eq!(cause_of(&lost), FailureCause::Metaspace);

        let both = failure(
            0,
            "x.RemoteTransportException: the remote task manager was lost\n\
             Caused by: java.lang.OutOfMemoryError: Java heap space",
        );
        assert_eq!(cause_of(&both), FailureCause::HeapSpace);
    }

    #[test]
    fn three_failures_in_a_quarter_hour_are_a_loop() {
        let bad = "a.Wrapper: x\n\tat Y\nCaused by: b.Bad: record 7\n\tat Z";
        let entries = |times: &[i64]| times.iter().map(|m| failure(*m, bad)).collect();

        let [looping] = &diagnose("RUNNING", entries(&[1, 5, 14, 30]))[..] else {
            panic!("expected one finding");
        };
        assert!(looping.repeating && !looping.job_is_down);
        assert_eq!((looping.count, looping.age_ms), (4, MINUTE));
        assert_eq!(looping.root, "b.Bad: record 7");
        assert!(!looping.suspect_machine);
        assert_eq!(looping.severity(), Severity::Critical);

        let occasional = &diagnose("RUNNING", entries(&[1, 20, 40]))[0];
        assert!(!occasional.repeating);
        assert_eq!(occasional.severity(), Severity::Warning);
    }

    #[test]
    fn suspects_a_machine_only_for_failures_it_can_cause() {
        let refused = "java.net.ConnectException: Connection refused";
        let found = |entries| diagnose("RUNNING", entries).remove(0).suspect_machine;

        assert!(found(vec![failure(1, refused), failure(2, refused)]));
        assert!(!found(vec![failure(1, refused)]));
        let mut elsewhere = failure(2, refused);
        elsewhere.endpoint = Some("tm2:1".into());
        assert!(!found(vec![failure(1, refused), elsewhere]));
    }

    #[test]
    fn a_job_that_failed_for_good_is_not_a_loop() {
        let failed = &diagnose("FAILED", (0..4).map(|m| failure(m, "x: y")).collect())[0];

        assert!(failed.job_is_down && !failed.repeating);
        assert_eq!(failed.count, 4);
    }

    #[test]
    fn old_failures_matter_only_for_a_job_that_failed() {
        let oom = || vec![failure(90, "java.lang.OutOfMemoryError: Java heap space")];

        assert_eq!(diagnose("RUNNING", oom()), []);

        let failed = &diagnose("FAILED", oom())[0];
        assert!(failed.job_is_down);
        assert_eq!(failed.age_ms, 90 * MINUTE);
    }

    #[test]
    fn keeps_an_oom_visible_behind_a_later_loss() {
        let found = diagnose(
            "RESTARTING",
            vec![
                failure(1, "x: TaskManager tm is no longer reachable."),
                failure(2, "java.lang.OutOfMemoryError: Java heap space"),
            ],
        );

        let causes: Vec<_> = found.iter().map(|f| (f.cause, f.job_is_down)).collect();
        assert_eq!(
            causes,
            [
                (FailureCause::TaskManagerLost, true),
                (FailureCause::HeapSpace, false)
            ]
        );
    }
}
