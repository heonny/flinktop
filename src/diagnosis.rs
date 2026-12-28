//! Rules that turn a job's measurements into findings. They only decide what is wrong
//! and where; `ui::advice` puts a finding into words.

mod cluster;
mod failures;

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

pub use cluster::{ClusterDiagnosis, NodeFinding, NodeProblem};
pub use failures::{Failure, FailureCause, known_cause};

use crate::api::{Checkpoints, ClusterOverview, JobDetail, LoadedJob, Vertex, is_diagnosed_state};

pub const BUSY_HIGH: f64 = 0.8;
/// Flink's back pressure docs grade up to 10% OK, up to 50% LOW and above that HIGH.
pub const BACKPRESSURE_LOW: f64 = 0.1;
pub const BACKPRESSURE_HIGH: f64 = 0.5;

/// How far the busiest subtask must be above the average to call the load uneven.
const SKEW_GAP: f64 = 0.3;

/// Share of the checkpoint timeout above which one slow checkpoint can start failing.
const NEAR_TIMEOUT: f64 = 0.5;

/// Flink's REST server refreshes metrics every `metrics.fetcher.update-interval`, 10 s by
/// default, so a shorter wait could confirm a spike by reading one sample twice.
const CONFIRM_AFTER: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    Warning,
    Critical,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Finding {
    Failure(Failure),
    Bottleneck(Bottleneck),
    /// Back pressure without a busy consumer to blame.
    UnexplainedBackpressure {
        vertex: VertexRef,
        backpressure: f64,
    },
    CheckpointsFailing(CheckpointsFailing),
    CheckpointNearTimeout {
        duration_ms: i64,
        timeout_ms: i64,
        unaligned_is_an_option: bool,
        bottleneck: Option<usize>,
    },
    CheckpointsBackToBack {
        average_ms: i64,
        interval_ms: i64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct VertexRef {
    pub id: String,
    /// The 1-based number the vertex table shows.
    pub number: usize,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Bottleneck {
    pub vertex: VertexRef,
    pub busy: f64,
    pub average_busy: Option<f64>,
    pub backpressure: f64,
    /// Upstream vertices held back by this one, by number. Empty when it is busy but
    /// nothing waits for it yet.
    pub waiting: Vec<usize>,
    /// The worst back pressure among `waiting`.
    pub waiting_backpressure: f64,
    pub parallelism: u32,
    pub max_parallelism: i64,
    pub is_last: bool,
    pub needs_more_slots: bool,
}

impl Bottleneck {
    pub fn is_skewed(&self) -> bool {
        self.parallelism > 1
            && self
                .average_busy
                .is_some_and(|average| self.busy - average >= SKEW_GAP)
    }

    pub fn is_at_max_parallelism(&self) -> bool {
        self.max_parallelism > 0 && i64::from(self.parallelism) >= self.max_parallelism
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CheckpointsFailing {
    /// When the latest failed, epoch millis.
    pub at: i64,
    pub failed: usize,
    pub finished: usize,
    pub latest_failed: bool,
    pub timed_out: bool,
    pub message: Option<String>,
    pub timeout_ms: i64,
    pub unaligned_is_an_option: bool,
    pub bottleneck: Option<usize>,
}

impl Finding {
    pub fn severity(&self) -> Severity {
        let critical = match self {
            Self::Failure(failure) => return failure.severity(),
            Self::Bottleneck(bottleneck) => bottleneck.waiting_backpressure > BACKPRESSURE_HIGH,
            Self::CheckpointsFailing(failing) => failing.latest_failed,
            Self::UnexplainedBackpressure { .. }
            | Self::CheckpointNearTimeout { .. }
            | Self::CheckpointsBackToBack { .. } => false,
        };
        if critical {
            Severity::Critical
        } else {
            Severity::Warning
        }
    }
}

impl Problem for Finding {
    fn severity(&self) -> Severity {
        self.severity()
    }

    fn confirm_after(&self) -> Duration {
        match self {
            Self::Bottleneck(_) | Self::UnexplainedBackpressure { .. } => CONFIRM_AFTER,
            // Failures and finished checkpoints are facts, not momentary samples.
            _ => Duration::ZERO,
        }
    }

    fn is_same_problem(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Bottleneck(a), Self::Bottleneck(b)) => a.vertex.id == b.vertex.id,
            (
                Self::UnexplainedBackpressure { vertex: a, .. },
                Self::UnexplainedBackpressure { vertex: b, .. },
            ) => a.id == b.id,
            (Self::Failure(a), Self::Failure(b)) => a.cause == b.cause,
            _ => std::mem::discriminant(self) == std::mem::discriminant(other),
        }
    }
}

pub trait Problem {
    fn severity(&self) -> Severity;
    /// How long it must last before it counts as more than a spike.
    fn confirm_after(&self) -> Duration;
    fn is_same_problem(&self, other: &Self) -> bool;
}

#[derive(Clone)]
struct Observed<F> {
    finding: F,
    /// `None` after a failed refresh: what happened meanwhile is unknown.
    since: Option<Instant>,
    confirmed: bool,
}

/// Carries over since when each finding has been seen. Confirmed ones come first, then
/// the most severe.
fn observe<F: Problem>(
    before: Vec<Observed<F>>,
    findings: Vec<F>,
    now: Instant,
) -> Vec<Observed<F>> {
    let mut observed: Vec<Observed<F>> = findings
        .into_iter()
        .map(|finding| {
            let since = before
                .iter()
                .find(|old| old.finding.is_same_problem(&finding))
                .and_then(|old| old.since)
                .unwrap_or(now);
            Observed {
                confirmed: now.duration_since(since) >= finding.confirm_after(),
                finding,
                since: Some(since),
            }
        })
        .collect();
    observed.sort_by_key(|o| Reverse((o.confirmed, o.finding.severity())));
    observed
}

impl<F: Problem> Observed<F> {
    fn wait(&self, now: Instant) -> Duration {
        let lasted = self.since.map_or(Duration::ZERO, |s| now.duration_since(s));
        self.finding.confirm_after().saturating_sub(lasted)
    }
}

/// The unconfirmed ones, and how much longer each has to last.
fn waiting<F: Problem>(
    observed: &[Observed<F>],
    now: Instant,
) -> impl Iterator<Item = (&F, Duration)> {
    observed
        .iter()
        .filter(|o| !o.confirmed)
        .map(move |o| (&o.finding, o.wait(now)))
}

fn start_waits_over<F>(observed: &mut [Observed<F>]) {
    for o in observed.iter_mut().filter(|o| !o.confirmed) {
        o.since = None;
    }
}

/// The findings of one job across refreshes.
#[derive(Clone)]
pub struct Diagnosis {
    pub jid: String,
    observed: Vec<Observed<Finding>>,
    /// Numbers of running vertices whose load Flink did not report.
    pub unmeasured: Vec<usize>,
    pub checkpoint_error: Option<String>,
    pub exception_error: Option<String>,
    /// The job failed, but no exception says why.
    pub cause_unknown: bool,
}

impl Diagnosis {
    /// `None` for a job that finished or was canceled. A failed one is diagnosed by its
    /// exceptions alone, as its load and checkpoints say nothing about now.
    pub fn next(
        previous: Option<Self>,
        job: &LoadedJob,
        cluster: &ClusterOverview,
        now: Instant,
    ) -> Option<Self> {
        let detail = &job.detail;
        let has_failed = detail.state == "FAILED";
        if !is_diagnosed_state(&detail.state) {
            return None;
        }
        let (checkpoints, checkpoint_error) = match &job.checkpoints {
            Some(Ok(checkpoints)) => (Some(checkpoints.as_ref()), None),
            // A failed job is not judged by its checkpoints.
            Some(Err(error)) if !has_failed => (None, Some(error.clone())),
            _ => (None, None),
        };
        let before = previous
            .filter(|diagnosis| diagnosis.jid == detail.jid)
            .map_or_else(Vec::new, |diagnosis| diagnosis.observed);
        let mut findings = match &job.exceptions {
            Some(Ok(exceptions)) => failures::findings(detail, exceptions, cluster.taskmanagers),
            // Failing to ask again does not undo a failure already seen.
            Some(Err(_)) => before
                .iter()
                .map(|old| &old.finding)
                .filter(|finding| matches!(finding, Finding::Failure(_)))
                .cloned()
                .collect(),
            None => Vec::new(),
        };
        let cause_unknown = has_failed && findings.is_empty();
        if !has_failed {
            findings.extend(self::findings(detail, checkpoints, cluster.slots_available));
        }
        let mut observed = observe(before, findings, now);
        link_checkpoints_to_bottleneck(&mut observed);
        Some(Self {
            jid: detail.jid.clone(),
            observed,
            unmeasured: if has_failed {
                Vec::new()
            } else {
                unmeasured(detail)
            },
            checkpoint_error,
            exception_error: job
                .exceptions
                .as_ref()
                .and_then(|e| e.as_ref().err().cloned()),
            cause_unknown,
        })
    }

    /// Whether something could not be judged.
    pub fn has_gaps(&self) -> bool {
        self.has_unread_parts() || self.cause_unknown
    }

    pub fn has_unread_parts(&self) -> bool {
        !self.unmeasured.is_empty()
            || self.checkpoint_error.is_some()
            || self.exception_error.is_some()
    }

    pub fn waiting(&self, now: Instant) -> impl Iterator<Item = (&Finding, Duration)> {
        waiting(&self.observed, now)
    }

    /// Starts the wait of unconfirmed findings over, for a refresh that failed.
    pub fn interrupt(&mut self) {
        start_waits_over(&mut self.observed);
    }

    pub fn confirmed(&self) -> impl Iterator<Item = &Finding> {
        self.observed
            .iter()
            .filter(|o| o.confirmed)
            .map(|o| &o.finding)
    }

    /// Seen, but not for long enough to rule out a spike.
    pub fn pending(&self) -> impl Iterator<Item = &Finding> {
        self.observed
            .iter()
            .filter(|o| !o.confirmed)
            .map(|o| &o.finding)
    }

    pub fn bottleneck_at(&self, number: usize) -> Option<&Finding> {
        self.confirmed()
            .find(|finding| matches!(finding, Finding::Bottleneck(b) if b.vertex.number == number))
    }

    pub fn is_waiting(&self, number: usize) -> bool {
        self.confirmed()
            .any(|finding| matches!(finding, Finding::Bottleneck(b) if b.waiting.contains(&number)))
    }
}

fn findings(
    detail: &JobDetail,
    checkpoints: Option<&Checkpoints>,
    free_slots: u32,
) -> Vec<Finding> {
    let bottlenecks = bottlenecks(detail, free_slots);
    let mut findings = unexplained_backpressure(detail, &bottlenecks);
    findings.extend(bottlenecks.into_iter().map(Finding::Bottleneck));
    if let Some(checkpoints) = checkpoints.filter(|c| c.is_enabled()) {
        findings.extend(checkpoint_findings(checkpoints));
    }
    findings
}

/// Lets checkpoint advice name the bottleneck, but only one that has been confirmed.
fn link_checkpoints_to_bottleneck(observed: &mut [Observed<Finding>]) {
    let confirmed = observed.iter().find_map(|o| match &o.finding {
        Finding::Bottleneck(b) if o.confirmed && !b.waiting.is_empty() => Some(b.vertex.number),
        _ => None,
    });
    for o in observed {
        if let Finding::CheckpointsFailing(CheckpointsFailing { bottleneck, .. })
        | Finding::CheckpointNearTimeout { bottleneck, .. } = &mut o.finding
        {
            *bottleneck = confirmed;
        }
    }
}

fn busy(vertex: &Vertex) -> Option<f64> {
    vertex.load.as_ref()?.busy_ratio
}

fn backpressure(vertex: &Vertex) -> Option<f64> {
    vertex.load.as_ref()?.backpressured_ratio
}

fn is_running(vertex: &Vertex) -> bool {
    vertex.status == "RUNNING"
}

/// Whether Flink reported the load of every running vertex. It collects metrics only once
/// asked, so the first answer about a job can lack them.
pub fn is_measured(detail: &JobDetail) -> bool {
    unmeasured(detail).is_empty()
}

/// Vertices that could hide a problem. Flink cannot measure the busy time of some
/// sources; one that is held back is known not to be the limit, any other could be.
fn unmeasured(detail: &JobDetail) -> Vec<usize> {
    let is_measured = |v: &Vertex| match (busy(v), backpressure(v)) {
        (Some(_), Some(_)) => true,
        (None, Some(bp)) => detail.inputs_of(&v.id).is_empty() && bp > BACKPRESSURE_LOW,
        _ => false,
    };
    (1..)
        .zip(&detail.vertices)
        .filter(|(_, v)| v.status != "FINISHED" && !(is_running(v) && is_measured(v)))
        .map(|(number, _)| number)
        .collect()
}

fn vertex_ref(number: usize, vertex: &Vertex) -> VertexRef {
    VertexRef {
        id: vertex.id.clone(),
        number,
        name: vertex.name.clone(),
    }
}

/// Busy vertices that are not themselves held back. One that is busy and also back
/// pressured is left out, as is one waiting for another busy vertex: whatever holds it
/// back comes first.
fn bottlenecks(detail: &JobDetail, free_slots: u32) -> Vec<Bottleneck> {
    let widest = detail.vertices.iter().map(|v| v.parallelism).max();
    let mut busy_vertices: Vec<Bottleneck> = (1..)
        .zip(&detail.vertices)
        .filter(|(_, vertex)| is_running(vertex))
        .filter_map(|(number, vertex)| {
            let busy = busy(vertex).filter(|busy| *busy >= BUSY_HIGH)?;
            let backpressure = backpressure(vertex).filter(|bp| *bp <= BACKPRESSURE_HIGH)?;
            let waiting = waiting_upstream(detail, &vertex.id);
            Some(Bottleneck {
                vertex: vertex_ref(number, vertex),
                busy,
                average_busy: vertex.load.as_ref()?.average_busy_ratio,
                backpressure,
                waiting_backpressure: waiting
                    .iter()
                    .filter_map(|number| self::backpressure(&detail.vertices[number - 1]))
                    .fold(0.0, f64::max),
                waiting,
                parallelism: vertex.parallelism,
                max_parallelism: vertex.max_parallelism,
                is_last: consumers(detail, &vertex.id).next().is_none(),
                // Vertices share slots by default, so a job takes as many slots as its
                // widest vertex, and only growing past that width needs another one.
                needs_more_slots: free_slots == 0 && Some(vertex.parallelism) == widest,
            })
        })
        .collect();
    let waiting: BTreeSet<usize> = busy_vertices
        .iter()
        .flat_map(|b| b.waiting.iter().copied())
        .collect();
    busy_vertices.retain(|b| !waiting.contains(&b.vertex.number));
    busy_vertices
}

/// Back pressure spreads from a slow vertex towards the sources, so this follows the
/// inputs for as long as they are back pressured.
fn waiting_upstream(detail: &JobDetail, vertex_id: &str) -> Vec<usize> {
    let mut waiting = BTreeSet::new();
    let mut to_visit = vec![vertex_id];
    while let Some(id) = to_visit.pop() {
        for input in detail.inputs_of(id) {
            let Some(number) = detail.vertex_number(&input.id) else {
                continue;
            };
            let held_back =
                backpressure(&detail.vertices[number - 1]).is_some_and(|bp| bp > BACKPRESSURE_LOW);
            if held_back && waiting.insert(number) {
                to_visit.push(&input.id);
            }
        }
    }
    waiting.into_iter().collect()
}

fn consumers<'a>(
    detail: &'a JobDetail,
    vertex_id: &'a str,
) -> impl Iterator<Item = &'a Vertex> + 'a {
    detail.vertices.iter().filter(move |candidate| {
        detail
            .inputs_of(&candidate.id)
            .iter()
            .any(|input| input.id == vertex_id)
    })
}

fn unexplained_backpressure(detail: &JobDetail, bottlenecks: &[Bottleneck]) -> Vec<Finding> {
    (1..)
        .zip(&detail.vertices)
        .filter(|(_, vertex)| is_running(vertex))
        .filter(|(number, _)| !bottlenecks.iter().any(|b| b.waiting.contains(number)))
        .filter_map(|(number, vertex)| {
            let backpressure = backpressure(vertex).filter(|bp| *bp > BACKPRESSURE_HIGH)?;
            // Without a consumer's load it may well be the cause, and `unmeasured` lists it.
            if consumers(detail, &vertex.id)
                .any(|c| busy(c).is_none() || self::backpressure(c).is_none())
            {
                return None;
            }
            // A back pressured consumer passes the question on to its own consumers.
            let passed_on = consumers(detail, &vertex.id)
                .any(|c| self::backpressure(c).is_some_and(|bp| bp > BACKPRESSURE_HIGH));
            (!passed_on).then(|| Finding::UnexplainedBackpressure {
                vertex: vertex_ref(number, vertex),
                backpressure,
            })
        })
        .collect()
}

fn checkpoint_findings(checkpoints: &Checkpoints) -> Vec<Finding> {
    let config = &checkpoints.config;
    let finished: Vec<_> = checkpoints
        .stats
        .history
        .iter()
        .filter(|entry| matches!(entry.status.as_str(), "COMPLETED" | "FAILED"))
        .collect();
    let failed: Vec<_> = finished.iter().filter(|e| e.status == "FAILED").collect();
    let completed: Vec<_> = finished
        .iter()
        .filter(|e| e.status == "COMPLETED")
        .collect();
    let unaligned_is_an_option = !config.unaligned_checkpoints
        && config.mode == "exactly_once"
        && config.max_concurrent == 1;

    let mut findings = Vec::new();
    if let Some(latest_failure) = failed.first() {
        let message = latest_failure.failure_message.clone();
        findings.push(Finding::CheckpointsFailing(CheckpointsFailing {
            at: latest_failure.trigger_timestamp + latest_failure.end_to_end_duration.max(0),
            failed: failed.len(),
            finished: finished.len(),
            latest_failed: finished[0].status == "FAILED",
            timed_out: message
                .as_deref()
                .is_some_and(|m| m.to_lowercase().contains("expired")),
            message,
            timeout_ms: config.timeout,
            unaligned_is_an_option,
            bottleneck: None,
        }));
    }
    if let Some(latest) = completed.first()
        && config.timeout > 0
        && latest.end_to_end_duration as f64 >= config.timeout as f64 * NEAR_TIMEOUT
    {
        findings.push(Finding::CheckpointNearTimeout {
            duration_ms: latest.end_to_end_duration,
            timeout_ms: config.timeout,
            unaligned_is_an_option,
            bottleneck: None,
        });
    }
    let total_ms: i64 = completed.iter().map(|e| e.end_to_end_duration).sum();
    if let Some(average_ms) = total_ms.checked_div(completed.len() as i64)
        && config.min_pause == 0
        && average_ms >= config.interval
    {
        findings.push(Finding::CheckpointsBackToBack {
            average_ms,
            interval_ms: config.interval,
        });
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{
        CheckpointConfig, CheckpointEntry, CheckpointStats, Plan, PlanInput, PlanNode, VertexLoad,
    };
    use std::sync::Arc;

    /// A chain `1 -> 2 -> ...` with the given busy and back pressure ratios.
    fn chain(loads: &[(f64, f64)]) -> JobDetail {
        let vertices = (1..)
            .zip(loads)
            .map(|(n, &(busy, bp))| Vertex {
                id: format!("v{n}"),
                name: format!("Vertex {n}"),
                status: "RUNNING".into(),
                parallelism: 4,
                max_parallelism: 128,
                load: Some(VertexLoad {
                    busy_ratio: Some(busy),
                    average_busy_ratio: Some(busy),
                    backpressured_ratio: Some(bp),
                    ..VertexLoad::default()
                }),
                ..Vertex::default()
            })
            .collect();
        let nodes = (1..=loads.len())
            .map(|n| PlanNode {
                id: format!("v{n}"),
                inputs: (n > 1)
                    .then(|| PlanInput {
                        id: format!("v{}", n - 1),
                        ..PlanInput::default()
                    })
                    .into_iter()
                    .collect(),
                ..PlanNode::default()
            })
            .collect();
        JobDetail {
            jid: "job".into(),
            state: "RUNNING".into(),
            vertices,
            plan: Plan { nodes },
            ..JobDetail::default()
        }
    }

    fn checkpoints(entries: &[(&str, i64, Option<&str>)]) -> Checkpoints {
        Checkpoints {
            config: CheckpointConfig {
                mode: "exactly_once".into(),
                interval: 10_000,
                timeout: 60_000,
                max_concurrent: 1,
                ..CheckpointConfig::default()
            },
            stats: CheckpointStats {
                history: entries
                    .iter()
                    .map(|&(status, duration, failure)| CheckpointEntry {
                        status: status.into(),
                        end_to_end_duration: duration,
                        failure_message: failure.map(str::to_owned),
                        ..CheckpointEntry::default()
                    })
                    .collect(),
                ..CheckpointStats::default()
            },
        }
    }

    fn only_bottleneck(detail: &JobDetail, free_slots: u32) -> Bottleneck {
        match findings(detail, None, free_slots).as_slice() {
            [Finding::Bottleneck(bottleneck)] => bottleneck.clone(),
            other => panic!("expected one bottleneck, got {other:?}"),
        }
    }

    #[test]
    fn blames_the_busy_vertex_and_lists_everything_waiting_for_it() {
        let bottleneck = only_bottleneck(
            &chain(&[(0.1, 0.9), (0.2, 0.8), (0.98, 0.02), (0.1, 0.0)]),
            2,
        );

        assert_eq!(bottleneck.vertex.number, 3);
        assert_eq!(bottleneck.waiting, [1, 2]);
        assert!(!bottleneck.is_last);
        assert!(!bottleneck.needs_more_slots);
        assert_eq!(
            Finding::Bottleneck(bottleneck).severity(),
            Severity::Critical
        );
    }

    #[test]
    fn a_busy_vertex_nothing_waits_for_is_only_a_warning() {
        let bottleneck = only_bottleneck(&chain(&[(0.9, 0.0), (0.1, 0.0)]), 0);

        assert!(bottleneck.waiting.is_empty());
        assert!(bottleneck.needs_more_slots);
        assert_eq!(
            Finding::Bottleneck(bottleneck).severity(),
            Severity::Warning
        );
    }

    #[test]
    fn mild_backpressure_behind_a_bottleneck_is_a_warning() {
        let bottleneck = only_bottleneck(&chain(&[(0.1, 0.2), (0.9, 0.0)]), 1);

        assert_eq!(bottleneck.waiting, [1]);
        assert_eq!(
            Finding::Bottleneck(bottleneck).severity(),
            Severity::Warning
        );
    }

    #[test]
    fn a_healthy_job_has_no_findings() {
        let detail = chain(&[(0.3, 0.05), (0.79, 0.0)]);
        let healthy = checkpoints(&[("IN_PROGRESS", 0, None), ("COMPLETED", 80, None)]);

        assert_eq!(findings(&detail, Some(&healthy), 1), []);
    }

    #[test]
    fn tells_a_hot_subtask_from_an_evenly_busy_vertex() {
        let mut detail = chain(&[(0.1, 0.9), (1.0, 0.0)]);
        assert!(!only_bottleneck(&detail, 1).is_skewed());

        detail.vertices[1].load.as_mut().unwrap().average_busy_ratio = Some(0.3);
        assert!(only_bottleneck(&detail, 1).is_skewed());

        detail.vertices[1].parallelism = 1;
        assert!(!only_bottleneck(&detail, 1).is_skewed());
    }

    #[test]
    fn reports_backpressure_without_a_busy_consumer_once_at_its_origin() {
        let found = findings(&chain(&[(0.1, 0.9), (0.1, 0.9), (0.2, 0.0)]), None, 1);

        assert!(
            matches!(
                found.as_slice(),
                [Finding::UnexplainedBackpressure { vertex, .. }] if vertex.number == 2
            ),
            "{found:?}"
        );
    }

    #[test]
    fn missing_metrics_are_unmeasured_and_blame_nothing() {
        let mut detail = chain(&[(0.1, 0.0), (0.9, 0.0), (0.9, 0.0)]);
        detail.vertices[1].load = None;
        detail.vertices[2].load = None;
        detail.vertices[2].status = "FINISHED".into();

        assert_eq!(findings(&detail, None, 1), []);
        assert_eq!(unmeasured(&detail), [2]);

        detail.vertices[0].load.as_mut().unwrap().busy_ratio = None;
        assert_eq!(unmeasured(&detail), [1, 2], "the source could be the limit");
        detail.vertices[0]
            .load
            .as_mut()
            .unwrap()
            .backpressured_ratio = Some(0.9);
        assert_eq!(unmeasured(&detail), [2], "the source is held back");
        assert_eq!(findings(&detail, None, 1), [], "its consumer is unknown");
    }

    #[test]
    fn a_restarting_job_is_unmeasured_rather_than_healthy() {
        let mut detail = chain(&[(0.1, 0.0), (0.9, 0.0)]);
        detail.state = "RESTARTING".into();
        for vertex in &mut detail.vertices {
            vertex.status = "CANCELED".into();
        }

        assert_eq!(findings(&detail, None, 1), []);
        assert_eq!(unmeasured(&detail), [1, 2]);
    }

    #[test]
    fn of_two_busy_vertices_in_a_row_blames_the_one_further_down() {
        let bottleneck = only_bottleneck(&chain(&[(0.1, 0.9), (0.9, 0.3), (0.95, 0.0)]), 1);

        assert_eq!(bottleneck.vertex.number, 3);
        assert_eq!(bottleneck.waiting, [1, 2]);
    }

    #[test]
    fn failing_checkpoints_are_critical_until_one_completes() {
        let detail = chain(&[(0.1, 0.9), (1.0, 0.0)]);
        let expired = Some("Checkpoint expired before completing.");
        let failing = |entries: &[(&str, i64, Option<&str>)]| {
            findings(&detail, Some(&checkpoints(entries)), 1)
                .into_iter()
                .find_map(|finding| match finding {
                    Finding::CheckpointsFailing(failing) => Some(failing),
                    _ => None,
                })
                .expect("a checkpoint failure")
        };

        let now = failing(&[("FAILED", 60_000, expired), ("COMPLETED", 80, None)]);
        assert!(now.latest_failed && now.timed_out && now.unaligned_is_an_option);
        assert_eq!((now.failed, now.finished), (1, 2));

        let recovered = failing(&[("COMPLETED", 80, None), ("FAILED", 5, Some("IO error"))]);
        assert!(!recovered.latest_failed && !recovered.timed_out);
    }

    #[test]
    fn warns_about_slow_and_back_to_back_checkpoints() {
        let detail = chain(&[(0.1, 0.0)]);
        let mut slow = checkpoints(&[("COMPLETED", 40_000, None), ("COMPLETED", 20_000, None)]);
        let found = findings(&detail, Some(&slow), 1);
        assert!(
            matches!(
                found.as_slice(),
                [
                    Finding::CheckpointNearTimeout {
                        duration_ms: 40_000,
                        ..
                    },
                    Finding::CheckpointsBackToBack {
                        average_ms: 30_000,
                        ..
                    },
                ]
            ),
            "{found:?}"
        );

        slow.config.min_pause = 5_000;
        assert_eq!(findings(&detail, Some(&slow), 1).len(), 1);
    }

    #[test]
    fn ignores_checkpoint_numbers_when_checkpointing_is_off() {
        let mut off = checkpoints(&[]);
        off.config.interval = i64::MAX;

        assert_eq!(findings(&chain(&[(0.1, 0.0)]), Some(&off), 1), []);
    }

    fn loaded(detail: JobDetail) -> LoadedJob {
        LoadedJob {
            detail,
            panel: None,
            checkpoints: Some(Ok(Arc::new(checkpoints(&[("FAILED", 5, None)])))),
            checkpoint: None,
            page: None,
            exceptions: Some(Ok(Arc::default())),
        }
    }

    fn linked_bottleneck(diagnosis: &Diagnosis) -> Option<usize> {
        diagnosis.confirmed().find_map(|finding| match finding {
            Finding::CheckpointsFailing(failing) => failing.bottleneck,
            _ => None,
        })
    }

    #[test]
    fn confirms_a_bottleneck_only_after_it_lasted() {
        let start = Instant::now();
        let hot = || loaded(chain(&[(0.1, 0.9), (1.0, 0.0)]));
        let step = |previous, job: LoadedJob, secs| {
            Diagnosis::next(
                previous,
                &job,
                &ClusterOverview::default(),
                start + Duration::from_secs(secs),
            )
        };

        let first = step(None, hot(), 0).unwrap();
        assert!(first.bottleneck_at(2).is_none());
        assert_eq!(first.pending().count(), 1);
        assert_eq!(first.confirmed().count(), 1, "checkpoints need no wait");

        assert_eq!(linked_bottleneck(&first), None, "not blamed while pending");

        let later = step(Some(first), hot(), 20).unwrap();
        assert!(later.bottleneck_at(2).is_some());
        assert_eq!(linked_bottleneck(&later), Some(2));
        assert!(later.is_waiting(1));

        let calm = step(Some(later), loaded(chain(&[(0.1, 0.0), (0.1, 0.0)])), 22).unwrap();
        let again = step(Some(calm), hot(), 24).unwrap();
        assert!(
            again.bottleneck_at(2).is_none(),
            "a gap starts the wait over"
        );
    }

    #[test]
    fn a_failed_refresh_restarts_the_wait_but_keeps_confirmed_findings() {
        let start = Instant::now();
        let step = |previous, secs| {
            let job = loaded(chain(&[(0.1, 0.9), (1.0, 0.0)]));
            Diagnosis::next(
                previous,
                &job,
                &ClusterOverview::default(),
                start + Duration::from_secs(secs),
            )
            .unwrap()
        };

        let mut diagnosis = step(None, 0);
        diagnosis.interrupt();
        let mut diagnosis = step(Some(diagnosis), 60);
        assert!(diagnosis.bottleneck_at(2).is_none());

        diagnosis = step(Some(diagnosis), 80);
        diagnosis.interrupt();
        assert!(step(Some(diagnosis), 82).bottleneck_at(2).is_some());
    }

    #[test]
    fn does_not_diagnose_a_finished_job() {
        let mut detail = chain(&[(1.0, 0.0)]);
        detail.state = "FINISHED".into();

        assert!(
            Diagnosis::next(
                None,
                &loaded(detail),
                &ClusterOverview::default(),
                Instant::now()
            )
            .is_none()
        );
    }

    #[test]
    fn a_failed_job_is_judged_by_its_exceptions_alone() {
        let mut detail = chain(&[(1.0, 0.0)]);
        detail.state = "FAILED".into();
        let diagnosis = Diagnosis::next(
            None,
            &loaded(detail),
            &ClusterOverview::default(),
            Instant::now(),
        )
        .unwrap();

        assert!(diagnosis.cause_unknown);
        assert_eq!(
            diagnosis.confirmed().count() + diagnosis.pending().count(),
            0
        );
        assert!(diagnosis.unmeasured.is_empty());
    }
}
