//! Findings about the JobManager and TaskManagers, from what the Cluster view and the
//! background scan load.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::{Observed, Problem, Severity, observe, start_waits_over, waiting};
use crate::api::{ClusterNodes, JvmLoad, Node};

/// A single sample can show a full heap just before a collection; one that is this full in
/// every sample for `HEAP_CONFIRM_AFTER` is not being freed.
const MEMORY_FULL: f64 = 0.9;
const HEAP_CONFIRM_AFTER: Duration = Duration::from_secs(60);

/// Share of time in garbage collection that visibly takes away from processing.
const GC_HIGH: f64 = 0.2;

/// Three times Flink's default `heartbeat.interval` of 10 s, and well before its default
/// `heartbeat.timeout` of 50 s.
const HEARTBEAT_LATE: Duration = Duration::from_secs(30);

/// How long a TaskManager that disappeared is still reported.
const LOST_SHOWN_FOR: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Clone, PartialEq)]
pub enum NodeProblem {
    HeapFull {
        used: i64,
        max: i64,
        gc_ratio: Option<f64>,
        /// Managed memory reserved but not used at all, which the heap could have.
        idle_managed: Option<i64>,
    },
    MetaspaceFull {
        used: i64,
        max: i64,
    },
    HeartbeatLate {
        silent: Duration,
    },
    /// Shown on the JobManager's row, as the TaskManager no longer has one.
    TaskManagerLost {
        id: String,
        ago: Duration,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodeFinding {
    pub node: Node,
    pub problem: NodeProblem,
}

impl Problem for NodeFinding {
    fn severity(&self) -> Severity {
        match self.problem {
            NodeProblem::HeartbeatLate { .. } => Severity::Critical,
            NodeProblem::HeapFull {
                gc_ratio: Some(gc), ..
            } if gc >= GC_HIGH => Severity::Critical,
            _ => Severity::Warning,
        }
    }

    fn confirm_after(&self) -> Duration {
        match self.problem {
            NodeProblem::HeapFull { .. } => HEAP_CONFIRM_AFTER,
            // Metaspace hardly shrinks while a job runs, and the other two have already
            // been watched for as long as they need.
            _ => Duration::ZERO,
        }
    }

    fn is_same_problem(&self, other: &Self) -> bool {
        self.node == other.node
            && match (&self.problem, &other.problem) {
                (
                    NodeProblem::TaskManagerLost { id: a, .. },
                    NodeProblem::TaskManagerLost { id: b, .. },
                ) => a == b,
                (a, b) => std::mem::discriminant(a) == std::mem::discriminant(b),
            }
    }
}

struct Heartbeat {
    reported_at: i64,
    /// When this value was first seen. Measuring how long it stays the same needs no
    /// agreement between this machine's clock and the JobManager's.
    seen_since: Instant,
}

/// The findings about the cluster's nodes across refreshes.
#[derive(Default)]
pub struct ClusterDiagnosis {
    observed: Vec<Observed<NodeFinding>>,
    heartbeats: BTreeMap<String, Heartbeat>,
    lost: BTreeMap<String, Instant>,
    /// Since when heartbeats have been watched without a gap.
    watched_since: Option<Instant>,
    /// Whether that is long enough for a late one to show.
    pub heartbeats_judged: bool,
    /// Nodes whose heap Flink did not report.
    pub unmeasured: Vec<Node>,
}

impl ClusterDiagnosis {
    pub fn update(&mut self, nodes: &ClusterNodes, now: Instant) {
        self.track_presence(nodes, now);
        let watched_since = *self.watched_since.get_or_insert(now);
        self.heartbeats_judged =
            nodes.taskmanagers.is_empty() || now.duration_since(watched_since) >= HEARTBEAT_LATE;
        let mut findings: Vec<NodeFinding> = self
            .lost
            .iter()
            .map(|(id, since)| NodeFinding {
                node: Node::JobManager,
                problem: NodeProblem::TaskManagerLost {
                    id: id.clone(),
                    ago: now.duration_since(*since),
                },
            })
            .collect();
        self.unmeasured.clear();
        let taskmanagers = nodes
            .taskmanagers
            .iter()
            .map(|tm| (Node::TaskManager(tm.id.clone()), tm.load.as_ref(), Some(tm)));
        for (node, load, tm) in
            std::iter::once((Node::JobManager, nodes.jobmanager.as_ref(), None)).chain(taskmanagers)
        {
            let heap_max = match tm {
                Some(tm) => Some(tm.hardware.free_memory),
                None => load.and_then(|l| l.heap_max),
            };
            let heap = load.and_then(|l| l.heap_used).zip(heap_max);
            if heap.is_none() {
                self.unmeasured.push(node.clone());
            }
            let managed = tm.map(|tm| tm.memory_configuration.managed_memory);
            let mut problems = Vec::new();
            if let Some(tm) = tm
                && let Some(heartbeat) = self.heartbeats.get(&tm.id)
            {
                let silent = now.duration_since(heartbeat.seen_since);
                if silent >= HEARTBEAT_LATE {
                    problems.push(NodeProblem::HeartbeatLate { silent });
                }
            }
            problems.extend(
                load.into_iter()
                    .flat_map(|l| memory_problems(l, heap, managed)),
            );
            findings.extend(problems.into_iter().map(|problem| NodeFinding {
                node: node.clone(),
                problem,
            }));
        }
        self.observed = observe(std::mem::take(&mut self.observed), findings, now);
    }

    fn track_presence(&mut self, nodes: &ClusterNodes, now: Instant) {
        let mut before = std::mem::take(&mut self.heartbeats);
        for tm in &nodes.taskmanagers {
            self.lost.remove(&tm.id);
            let heartbeat = before
                .remove(&tm.id)
                .filter(|old| old.reported_at == tm.last_heartbeat)
                .unwrap_or(Heartbeat {
                    reported_at: tm.last_heartbeat,
                    seen_since: now,
                });
            self.heartbeats.insert(tm.id.clone(), heartbeat);
        }
        self.lost.extend(before.into_keys().map(|id| (id, now)));
        self.lost
            .retain(|_, since| now.duration_since(*since) < LOST_SHOWN_FOR);
    }

    /// For a time without data, as when a refresh failed. Which
    /// TaskManagers existed is kept, so one that disappeared meanwhile is still noticed.
    pub fn interrupt(&mut self, now: Instant) {
        start_waits_over(&mut self.observed);
        self.watched_since = None;
        self.heartbeats_judged = false;
        for heartbeat in self.heartbeats.values_mut() {
            heartbeat.seen_since = now;
        }
    }

    pub fn confirmed(&self) -> impl Iterator<Item = &NodeFinding> {
        self.observed
            .iter()
            .filter(|o| o.confirmed)
            .map(|o| &o.finding)
    }

    pub fn pending(&self) -> impl Iterator<Item = &NodeFinding> {
        self.observed
            .iter()
            .filter(|o| !o.confirmed)
            .map(|o| &o.finding)
    }

    pub fn waiting(&self, now: Instant) -> impl Iterator<Item = (&NodeFinding, Duration)> {
        waiting(&self.observed, now)
    }

    pub fn of_node<'a>(&'a self, node: &'a Node) -> impl Iterator<Item = &'a NodeFinding> {
        self.confirmed()
            .filter(move |finding| &finding.node == node)
    }
}

fn is_full(used: i64, max: i64) -> bool {
    max > 0 && used as f64 >= max as f64 * MEMORY_FULL
}

fn memory_problems(
    load: &JvmLoad,
    heap: Option<(i64, i64)>,
    managed: Option<i64>,
) -> Vec<NodeProblem> {
    let mut problems = Vec::new();
    if let Some((used, max)) = heap.filter(|(used, max)| is_full(*used, *max)) {
        problems.push(NodeProblem::HeapFull {
            used,
            max,
            gc_ratio: load.gc_ratio,
            idle_managed: managed.filter(|size| *size > 0 && load.managed_used == Some(0)),
        });
    }
    if let Some((used, max)) = load
        .metaspace_used
        .zip(load.metaspace_max)
        .filter(|(used, max)| is_full(*used, *max))
    {
        problems.push(NodeProblem::MetaspaceFull { used, max });
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Hardware, MemoryConfiguration, TaskManager};

    fn taskmanager(id: &str, heartbeat: i64, heap_used: i64) -> TaskManager {
        TaskManager {
            id: id.into(),
            last_heartbeat: heartbeat,
            hardware: Hardware {
                free_memory: 100,
                ..Hardware::default()
            },
            memory_configuration: MemoryConfiguration {
                managed_memory: 40,
                ..MemoryConfiguration::default()
            },
            load: Some(JvmLoad {
                heap_used: Some(heap_used),
                managed_used: Some(0),
                ..JvmLoad::default()
            }),
            ..TaskManager::default()
        }
    }

    fn cluster(taskmanagers: Vec<TaskManager>) -> ClusterNodes {
        ClusterNodes {
            jobmanager: Some(JvmLoad {
                heap_used: Some(10),
                heap_max: Some(100),
                ..JvmLoad::default()
            }),
            taskmanagers,
        }
    }

    fn at(start: Instant, secs: u64) -> Instant {
        start + Duration::from_secs(secs)
    }

    #[test]
    fn a_heap_is_full_only_when_no_sample_shows_it_freed() {
        let start = Instant::now();
        let mut diagnosis = ClusterDiagnosis::default();
        let mut sample = |secs, heap| {
            // The heartbeat moves with time, as it does for a healthy TaskManager.
            let nodes = cluster(vec![taskmanager("a", secs as i64, heap)]);
            diagnosis.update(&nodes, at(start, secs));
            (diagnosis.confirmed().count(), diagnosis.pending().count())
        };

        assert_eq!(sample(0, 95), (0, 1));
        assert_eq!(sample(40, 50), (0, 0), "collected");
        assert_eq!(sample(50, 95), (0, 1));
        assert_eq!(sample(100, 95), (0, 1));
        assert_eq!(sample(110, 95), (1, 0));
        assert!(matches!(
            diagnosis.confirmed().next().unwrap().problem,
            NodeProblem::HeapFull {
                idle_managed: Some(40),
                ..
            }
        ));
    }

    #[test]
    fn a_heartbeat_is_late_when_its_time_stops_moving() {
        let start = Instant::now();
        let mut diagnosis = ClusterDiagnosis::default();
        let node = Node::TaskManager("a".into());
        let mut sample = |secs, heartbeat| {
            let nodes = cluster(vec![taskmanager("a", heartbeat, 10)]);
            diagnosis.update(&nodes, at(start, secs));
            diagnosis.of_node(&node).count()
        };

        assert_eq!(sample(0, 1), 0);
        assert_eq!(sample(29, 1), 0);
        assert_eq!(sample(30, 1), 1);
        assert_eq!(sample(32, 2), 0);
        assert!(diagnosis.heartbeats_judged);

        diagnosis.interrupt(at(start, 90));
        diagnosis.update(&cluster(vec![taskmanager("a", 2, 10)]), at(start, 100));
        assert_eq!(diagnosis.confirmed().count(), 0, "nobody looked meanwhile");
        assert!(!diagnosis.heartbeats_judged);
    }

    #[test]
    fn reports_a_lost_taskmanager_until_it_returns_or_time_passes() {
        let start = Instant::now();
        let mut diagnosis = ClusterDiagnosis::default();
        let mut sample = |secs, ids: &[&str]| {
            let tms = ids.iter().map(|id| taskmanager(id, secs as i64, 10));
            diagnosis.update(&cluster(tms.collect()), at(start, secs));
            diagnosis.of_node(&Node::JobManager).count()
        };

        assert_eq!(sample(0, &["a", "b"]), 0);
        assert_eq!(sample(5, &["a"]), 1);
        assert_eq!(sample(10, &["a", "b"]), 0);
        assert_eq!(sample(15, &["a", "c"]), 1);
        assert_eq!(sample(614, &["a", "c"]), 1);
        assert_eq!(sample(615, &["a", "c"]), 0);
    }

    #[test]
    fn a_node_without_metrics_is_unmeasured() {
        let mut diagnosis = ClusterDiagnosis::default();
        let mut silent = taskmanager("a", 1, 10);
        silent.load = None;
        diagnosis.update(&cluster(vec![silent]), Instant::now());

        assert_eq!(diagnosis.unmeasured, [Node::TaskManager("a".into())]);
        assert_eq!(diagnosis.confirmed().count(), 0);
    }

    #[test]
    fn a_full_metaspace_needs_no_wait() {
        let mut diagnosis = ClusterDiagnosis::default();
        let mut tm = taskmanager("a", 1, 10);
        let load = tm.load.as_mut().unwrap();
        (load.metaspace_used, load.metaspace_max) = (Some(95), Some(100));
        diagnosis.update(&cluster(vec![tm]), Instant::now());

        assert_eq!(diagnosis.confirmed().count(), 1);
    }
}
