//! Finds the lines of a log that can explain a problem.

use std::collections::HashMap;

use crate::api::Node;
use crate::diagnosis::{FailureCause, known_cause};

/// Flink takes up to 50 seconds to notice that a TaskManager is gone.
const BEFORE_MS: i64 = 2 * 60 * 1000;
/// For clocks that differ a little. What comes later is no cause.
const AFTER_MS: i64 = 5 * 1000;
/// More lines do not make it clearer.
const MOST_CLUES: usize = 8;
/// A line can hold a whole record.
const LONGEST_TEXT: usize = 500;
const JOB_ID_LENGTH: usize = 32;

#[derive(Debug, Clone, PartialEq)]
pub struct LogScope {
    pub jid: Option<String>,
    pub taskmanager: Option<String>,
    /// When it happened, epoch millis.
    pub at: i64,
    /// Up to when its reason can still be logged, epoch millis.
    pub until: i64,
    /// What is known already, and not worth finding again.
    pub known: Option<FailureCause>,
    pub known_root: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unusable {
    /// No line starts with a time as Flink's own logging configuration writes it.
    NoTimes,
    /// It begins after the problem, as after a restart or when a new file was begun.
    TooRecent,
    NothingThen,
    /// It begins shortly before the problem, so the start may be missing.
    Partial,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    ContainerKilled,
    DiskFull,
    TooManyFiles,
    AccessDenied,
    ShutDown,
    CheckpointExpired,
    Known(FailureCause),
}

/// The first match wins. Texts are lower case.
const REASON_TEXTS: [(Reason, &[&str]); 6] = [
    (
        Reason::ContainerKilled,
        &[
            "oomkilled",
            "exit code 137",
            "exitcode=137",
            "beyond physical memory",
            "beyond the 'physical' memory limit",
        ],
    ),
    (Reason::DiskFull, &["no space left on device"]),
    (Reason::TooManyFiles, &["too many open files"]),
    (
        Reason::AccessDenied,
        &[
            "permission denied",
            "accessdenied",
            "mkdirs failed to create",
        ],
    ),
    (
        Reason::ShutDown,
        &["the taskexecutor is shutting down", "received signal 15"],
    ),
    (Reason::CheckpointExpired, &["expired before completing"]),
];

#[derive(Debug, Clone, PartialEq)]
pub struct LogClue {
    /// As the log shows it, without the date.
    pub time: String,
    pub message: String,
    /// The innermost exception logged with it.
    pub root: Option<String>,
    pub reason: Option<Reason>,
    /// How often it came within the time that was searched.
    pub count: usize,
}

/// One entry of the log: a line that starts with a time, and those up to the next.
struct Entry<'a> {
    time: &'a str,
    header: &'a str,
    message: &'a str,
    root: Option<&'a str>,
    text: String,
}

/// The likely reasons first, then the rest in the order it was logged.
pub fn search(
    text: &str,
    node: &Node,
    scope: &LogScope,
    utc_offset: i64,
) -> (Vec<LogClue>, Option<Unusable>) {
    let at = scope.at + utc_offset;
    let range = at - BEFORE_MS..=scope.until + utc_offset + AFTER_MS;
    let mut first_time = None;
    let mut entries: Vec<Entry> = Vec::new();
    let mut is_inside = false;
    for line in text.lines() {
        if let Some(time) = local_time(line) {
            first_time.get_or_insert(time);
            is_inside = range.contains(&time);
            if is_inside {
                entries.push(Entry::new(line));
            }
        } else if is_inside && let Some(entry) = entries.last_mut() {
            entry.add(line);
        }
    }
    let unusable = match first_time {
        None => Some(Unusable::NoTimes),
        Some(first) if first > *range.end() => Some(Unusable::TooRecent),
        Some(first) if first > *range.start() => Some(Unusable::Partial),
        Some(_) if entries.is_empty() => Some(Unusable::NothingThen),
        Some(_) => None,
    };

    let mut clues: Vec<LogClue> = Vec::new();
    let mut seen = HashMap::new();
    for clue in entries.iter().filter_map(|entry| entry.clue(node, scope)) {
        let root = clue.root.as_deref().map(without_digits);
        let index = *seen
            .entry((without_digits(&clue.message), root))
            .or_insert(clues.len());
        match clues.get_mut(index) {
            Some(other) => other.count += 1,
            None => clues.push(clue),
        }
    }
    clues.sort_by_key(|clue| clue.reason.is_none());
    clues.truncate(MOST_CLUES);
    (clues, unusable)
}

impl<'a> Entry<'a> {
    fn new(line: &'a str) -> Self {
        let (header, message) = line.split_once(" - ").unwrap_or((line, line));
        Self {
            // After the date, up to the second.
            time: line.get(11..19).unwrap_or(line),
            header,
            message: message.trim(),
            root: None,
            text: line.to_lowercase(),
        }
    }

    fn add(&mut self, line: &'a str) {
        let is_frame = line.starts_with(char::is_whitespace);
        let cause = line.trim_start().strip_prefix("Caused by: ");
        if let Some(cause) = cause {
            self.root = Some(cause);
        } else if self.root.is_none() && !is_frame && !line.is_empty() {
            self.root = Some(line);
        }
        if !is_frame || cause.is_some() {
            self.text.push('\n');
            self.text.push_str(&line.to_lowercase());
        }
    }

    fn clue(&self, node: &Node, scope: &LogScope) -> Option<LogClue> {
        // What the JobManager logs about requests like those of flinktop.
        let is_request = self.header.contains(".runtime.rest.");
        // Flink reports the failures of the job itself as exceptions. Which job a failed task
        // belongs to is not logged, so it could be another one.
        let is_task_failure = self.message.contains(" switched from ");
        if is_request || is_task_failure || self.is_about_another_job(scope) {
            return None;
        }
        // The JobManager logs about every job and node.
        let is_related = matches!(node, Node::TaskManager(_)) || self.is_related(scope);
        // Pekko connects the nodes of Flink, so what it cannot reach is no other system.
        let can_explain = is_related && !self.header.contains(".pekko.");
        let reason = can_explain
            .then(|| self.reason())
            .flatten()
            .filter(|reason| self.can_blame(*reason, scope));
        let has_level = |level| self.header.split_whitespace().any(|word| word == level);
        let is_severe = has_level("ERROR") || has_level("FATAL");
        let is_notable = is_severe || (has_level("WARN") && is_related);
        let is_known = self.root.is_some() && self.root == scope.known_root.as_deref();
        if reason.is_none() && (!is_notable || is_known) {
            return None;
        }
        Some(LogClue {
            time: self.time.to_owned(),
            message: shortened(self.message),
            root: self.root.map(shortened),
            reason,
            count: 1,
        })
    }

    fn reason(&self) -> Option<Reason> {
        let own = REASON_TEXTS
            .iter()
            .find(|(_, needles)| needles.iter().any(|needle| self.text.contains(needle)))
            .map(|(reason, _)| *reason);
        own.or_else(|| {
            known_cause(&self.text)
                // That it was lost is where the search began.
                .filter(|cause| *cause != FailureCause::TaskManagerLost)
                .map(Reason::Known)
        })
    }

    fn can_blame(&self, reason: Reason, scope: &LogScope) -> bool {
        use FailureCause::{CheckpointFailures, ExternalSystem, NetworkBuffers, NoSlots};
        if scope
            .known
            .is_some_and(|known| reason == Reason::Known(known))
        {
            return false;
        }
        // Flink goes on without a checkpoint until too many in a row have failed.
        if scope.known.is_some_and(|known| known != CheckpointFailures)
            && self.message.to_lowercase().contains("checkpoint")
        {
            return false;
        }
        // These concern one job and not the process, which can run tasks of others as well.
        let is_of_a_job = matches!(
            reason,
            Reason::AccessDenied
                | Reason::CheckpointExpired
                | Reason::Known(ExternalSystem | NoSlots | NetworkBuffers | CheckpointFailures)
        );
        !is_of_a_job || self.mentions_job(scope)
    }

    fn mentions_job(&self, scope: &LogScope) -> bool {
        scope
            .jid
            .as_ref()
            .is_some_and(|jid| self.text.contains(jid))
    }

    fn is_related(&self, scope: &LogScope) -> bool {
        self.mentions_job(scope)
            || scope.taskmanager.as_ref().is_some_and(|id| {
                let id = id.to_lowercase();
                has_word(&self.text, &id) || address(&id).is_some_and(|a| has_word(&self.text, a))
            })
    }

    fn is_about_another_job(&self, scope: &LogScope) -> bool {
        let Some(jid) = &scope.jid else {
            return false;
        };
        let ids = self.text.split("job ").skip(1).filter_map(|rest| {
            rest.get(..JOB_ID_LENGTH)
                .filter(|id| id.bytes().all(|byte| byte.is_ascii_hexdigit()))
        });
        let mut ids = ids.peekable();
        ids.peek().is_some() && ids.all(|id| id != jid)
    }
}

/// The id Flink makes up is the address and a random part, and Pekko logs only the address.
/// One that was configured, or the name of a pod, is no address.
fn address(id: &str) -> Option<&str> {
    let (address, _) = id.rsplit_once('-')?;
    let (_, port) = address.rsplit_once(':')?;
    let is_port = !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit());
    is_port.then_some(address)
}

/// Not as a part of another name: `tm-1` is not in `tm-10`, `tm-1-2` or `my-tm-1`.
fn has_word(text: &str, word: &str) -> bool {
    let is_part = |ch: char| ch.is_alphanumeric() || matches!(ch, '-' | '_');
    // An address is followed by the random part of the id.
    let ends = |rest: &str| match rest.chars().next() {
        Some('-') => address(&format!("{word}-")).is_some(),
        next => !next.is_some_and(is_part),
    };
    text.match_indices(word)
        .any(|(at, _)| !text[..at].ends_with(is_part) && ends(&text[at + word.len()..]))
}

fn shortened(text: &str) -> String {
    match text.char_indices().nth(LONGEST_TEXT) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.to_owned(),
    }
}

fn without_digits(text: &str) -> String {
    text.chars().filter(|ch| !ch.is_ascii_digit()).collect()
}

/// The time a line starts with, `2026-12-28 07:19:09,075`, in millis since 1970 on the clock
/// that wrote it.
// ponytail: only the format of Flink's own logging configuration; others are said to be
// unusable.
fn local_time(line: &str) -> Option<i64> {
    let bytes = line.as_bytes();
    let number = |from: usize, to: usize| {
        let digits = bytes.get(from..to)?;
        digits.iter().try_fold(0i64, |sum, byte| {
            byte.is_ascii_digit()
                .then(|| sum * 10 + i64::from(byte - b'0'))
        })
    };
    let has =
        |at: usize, separators: &[u8]| bytes.get(at).is_some_and(|byte| separators.contains(byte));
    let is_separated =
        has(4, b"-") && has(7, b"-") && has(10, b" T") && has(13, b":") && has(16, b":");
    if !is_separated {
        return None;
    }
    let days = days_from_civil(number(0, 4)?, number(5, 7)?, number(8, 10)?);
    let seconds = number(11, 13)? * 3600 + number(14, 16)? * 60 + number(17, 19)?;
    let millis = if has(19, b",.") { number(20, 23) } else { None };
    Some((days * 86_400 + seconds) * 1000 + millis.unwrap_or(0))
}

/// The inverse of `civil_from_days` in `ui::clock`, with years that begin in March as well.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let cycle = year.div_euclid(400);
    let year_of_cycle = year.rem_euclid(400);
    let month_from_march = (month + 9) % 12;
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1;
    let day_of_cycle = year_of_cycle * 365 + year_of_cycle / 4 - year_of_cycle / 100 + day_of_year;
    cycle * 146_097 + day_of_cycle - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    const JID: &str = "cc1578a2ef3dd1ad7a6fec0d2e6f8abd";
    const OTHER: &str = "53f1fd52123f08166f0e19eea4eb33ba";

    fn scope() -> LogScope {
        LogScope {
            jid: Some(JID.into()),
            taskmanager: Some("10.0.0.4:39883-65cb2e".into()),
            // 2026-12-28 07:20:00 UTC
            at: 1_798_442_400_000,
            until: 1_798_442_400_000,
            known: None,
            known_root: None,
        }
    }

    fn found(node: &Node, log: &str) -> Vec<LogClue> {
        search(log, node, &scope(), 0).0
    }

    #[test]
    fn reads_the_time_of_a_line() {
        let at = |line| local_time(line);
        assert_eq!(
            at("2026-12-28 07:20:00,733 WARN x"),
            Some(1_798_442_400_733)
        );
        assert_eq!(at("2024-02-29T00:00:00 x"), Some(1_709_164_800_000));
        assert_eq!(at("1970-01-01 00:00:01"), Some(1000));
        assert_eq!(at("	at a.B.c(B.java:1)"), None);
        assert_eq!(at("2026-12-28"), None);
        assert_eq!(at("완료 2026-12-28 07:20:00"), None);
    }

    /// As logged by Flink 2.3.1, whose REST API says only "Failure to finalize checkpoint."
    #[test]
    fn finds_why_a_checkpoint_could_not_be_saved() {
        let failed = |second: u32, id: u32| {
            format!(
                "2026-12-28 07:19:{second:02},733 WARN  org.apache.flink.runtime.checkpoint.CheckpointFailureManager [] - Failed to trigger or complete checkpoint {id} for job {JID}. ({id} consecutive failed attempts so far)\n\
                 org.apache.flink.runtime.checkpoint.CheckpointException: Failure to finalize checkpoint.\n\
                 \tat org.apache.flink.X.y(X.java:1)\n\
                 Caused by: java.io.IOException: Mkdirs failed to create file:/ck/chk-14\n\
                 \t... 8 more\n"
            )
        };
        let log = failed(50, 3) + &failed(52, 14);
        let clues = found(&Node::JobManager, &log);
        assert_eq!(clues.len(), 1);
        assert_eq!(clues[0].count, 2);
        assert_eq!(clues[0].time, "07:19:50");
        assert_eq!(clues[0].reason, Some(Reason::AccessDenied));
        let root = "java.io.IOException: Mkdirs failed to create file:/ck/chk-14";
        assert_eq!(clues[0].root.as_deref(), Some(root));
    }

    #[test]
    fn leaves_out_other_jobs_other_times_and_the_requests_of_flinktop() {
        let log = format!(
            "2026-12-28 07:00:00,000 ERROR a.B [] - Too long ago\n\
             2026-12-28 07:19:58,000 WARN  a.B [] - Checkpoint 5 of job {OTHER} expired before completing.\n\
             2026-12-28 07:19:58,100 ERROR org.apache.flink.runtime.rest.handler.X [] - Unhandled exception.\n\
             2026-12-28 07:19:58,200 WARN  a.B [] - Something else\n\
             2026-12-28 07:19:58,300 WARN  a.B [] - Association with [pekko.tcp://flink@10.0.0.4:39883] has failed\n\
             2026-12-28 07:19:59,000 INFO  a.B [] - Closing TaskExecutor connection 10.0.0.4:39883-65cb2e because: The TaskExecutor is shutting down.\n\
             2026-12-28 07:21:00,000 ERROR a.B [] - Too late\n"
        );
        let clues = found(&Node::JobManager, &log);
        let messages: Vec<_> = clues.iter().map(|clue| &clue.message[..11]).collect();
        assert_eq!(messages, ["Closing Tas", "Association"], "reasons first");
        assert_eq!(clues[0].reason, Some(Reason::ShutDown));

        let on_taskmanager = found(&Node::TaskManager("t".into()), &log);
        let names_another = |clue: &LogClue| clue.message.contains(OTHER);
        assert!(!on_taskmanager.iter().any(names_another));
        assert!(
            on_taskmanager
                .iter()
                .any(|clue| clue.message == "Something else")
        );
    }

    /// All seen in the log of a JobManager with several jobs.
    #[test]
    fn does_not_blame_a_job_for_what_happened_to_another() {
        let log = "2026-12-28 07:19:58,000 INFO  a.ExecutionGraph [] - Source (1/1) (fc893d28_0_330) switched from RUNNING to FAILED on 10.0.0.4:39883-65cb2e.\n\
                   java.net.ConnectException: Connection refused\n\
                   2026-12-28 07:19:58,100 WARN  a.JobMaster [] - Error while processing AcknowledgeCheckpoint message\n\
                   Caused by: java.io.IOException: Mkdirs failed to create file:/ck/chk-14\n\
                   2026-12-28 07:19:58,200 WARN  org.apache.pekko.remote.X [] - Association with [pekko.tcp://flink@10.0.0.4:39883] has failed: java.net.NoRouteToHostException\n";
        let clues = found(&Node::JobManager, log);
        assert_eq!(clues.len(), 1, "{clues:?}");
        assert!(clues[0].message.starts_with("Association"));
        assert_eq!(clues[0].reason, None);
    }

    #[test]
    fn does_not_repeat_what_is_known() {
        let log = "2026-12-28 07:20:00,000 WARN  a.Task [] - Retrying\n\
                   java.lang.OutOfMemoryError: Java heap space\n";
        let node = Node::TaskManager("t".into());
        let mut scope = scope();
        let reasons = |scope: &LogScope| {
            let (clues, _) = search(log, &node, scope, 0);
            clues.iter().map(|clue| clue.reason).collect::<Vec<_>>()
        };
        let full = FailureCause::HeapSpace;
        assert_eq!(reasons(&scope), [Some(Reason::Known(full))]);
        scope.known = Some(full);
        assert_eq!(reasons(&scope), [None]);
        scope.known_root = Some("java.lang.OutOfMemoryError: Java heap space".into());
        assert!(reasons(&scope).is_empty());
    }

    #[test]
    fn says_when_a_log_cannot_answer() {
        let search = |log| search(log, &Node::JobManager, &scope(), 0).1;
        assert_eq!(search("[INFO] started\n"), Some(Unusable::NoTimes));
        let later = "2026-12-28 08:00:00,000 INFO a.B [] - started\n";
        assert_eq!(search(later), Some(Unusable::TooRecent));
        let during = "2026-12-28 07:19:00,000 INFO a.B [] - started\n";
        assert_eq!(search(during), Some(Unusable::Partial));
        let before = "2026-12-28 07:00:00,000 INFO a.B [] - started\n";
        assert_eq!(search(before), Some(Unusable::NothingThen));
        assert_eq!(search(&(before.to_owned() + during)), None);
    }

    #[test]
    fn a_problem_that_lasts_can_be_explained_late() {
        let log = "2026-12-28 07:20:20,000 ERROR a.B [] - Fatal error\n\
                   java.lang.OutOfMemoryError: Java heap space\n";
        let mut scope = scope();
        let count = |scope: &LogScope| {
            search(log, &Node::TaskManager("t".into()), scope, 0)
                .0
                .len()
        };
        assert_eq!(count(&scope), 0);
        scope.until += 40_000;
        assert_eq!(count(&scope), 1);
    }

    #[test]
    fn tells_taskmanagers_with_similar_names_apart() {
        assert_eq!(address("10.0.0.4:39883-65cb2e"), Some("10.0.0.4:39883"));
        assert_eq!(address("flink-taskmanager-1-1"), None);
        assert_eq!(address("tm-1"), None);
        assert_eq!(address("rack:a-1"), None);
        assert!(has_word("connection tm-1 because", "tm-1"));
        for other in ["tm-2", "tm-10", "tm-1-2", "my-tm-1"] {
            assert!(!has_word(other, "tm-1"), "{other}");
        }
        assert!(has_word("flink@10.0.0.4:39883]", "10.0.0.4:39883"));
        assert!(has_word("10.0.0.4:39883-65cb2e is", "10.0.0.4:39883"));
        assert!(!has_word("10.0.0.4:398831", "10.0.0.4:39883"));
    }

    #[test]
    fn a_checkpoint_or_a_neighbor_that_fails_is_no_cause_of_a_failure() {
        let reasons = |known, node: &Node, message: &str, root: &str| {
            let log = format!("2026-12-28 07:19:58,000 WARN  a.B [] - {message}\n{root}\n");
            let scope = LogScope { known, ..scope() };
            let (clues, _) = search(&log, node, &scope, 0);
            clues.iter().map(|clue| clue.reason).collect::<Vec<_>>()
        };
        let denied = "java.io.IOException: Mkdirs failed to create file:/ck";
        let checkpoint = format!("Failed to trigger or complete checkpoint 4 for job {JID}.");
        let of_checkpoint = |known| reasons(known, &Node::JobManager, &checkpoint, denied);
        assert_eq!(of_checkpoint(None), [Some(Reason::AccessDenied)]);
        assert_eq!(of_checkpoint(Some(FailureCause::Other)), [None]);

        let on_taskmanager = |root| {
            let node = Node::TaskManager("t".into());
            reasons(Some(FailureCause::Other), &node, "Retrying", root)
        };
        assert_eq!(on_taskmanager("java.net.ConnectException: refused"), [None]);
        let full = "java.io.IOException: No space left on device";
        assert_eq!(on_taskmanager(full), [Some(Reason::DiskFull)]);
    }

    #[test]
    fn a_storm_of_warnings_and_a_huge_line_take_no_time() {
        let mut log = format!(
            "2026-12-28 07:19:58,000 ERROR a.B [] - {}\n",
            "완".repeat(900_000)
        );
        for line in 0..20_000 {
            let letters: String = line
                .to_string()
                .bytes()
                .map(|b| char::from(b + 49))
                .collect();
            log += &format!("2026-12-28 07:19:58,000 WARN  a.B [] - {letters}\n");
        }
        let started = std::time::Instant::now();
        let clues = found(&Node::TaskManager("t".into()), &log);
        assert_eq!(clues.len(), MOST_CLUES);
        assert_eq!(clues[0].message.chars().count(), LONGEST_TEXT + 3);
        assert!(started.elapsed().as_secs() < 5, "{:?}", started.elapsed());
    }
}
