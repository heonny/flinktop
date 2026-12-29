//! Reads what the diagnosis of all jobs and nodes needs, in the background.
//!
//! Every job costs a request per vertex and four more. On a fast network that is a few
//! milliseconds, but at a 30 ms round trip 30 jobs of 4 vertices took 7.6 s one request after
//! the other, so this has threads of its own, where it cannot hold up the refresh of the open
//! view.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

use crate::api::{Client, ClusterNodes, LoadedJob, at_once};
use crate::diagnosis::is_measured;

/// Flink refreshes the metrics behind its REST API every 10 s by default.
const SCAN_EVERY: Duration = Duration::from_secs(10);

/// The scan may take this share of the refresh interval; jobs left over come first in the
/// next round.
const SHARE_OF_INTERVAL: u32 = 4;

/// The first round may take longer, as the start screen waits for it.
pub const FIRST_ROUND: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq)]
pub struct ScanTarget {
    pub jid: String,
    pub state: String,
}

pub struct JobScan {
    pub target: ScanTarget,
    pub loaded: Result<LoadedJob, String>,
}

struct Scanned {
    state: String,
    at: Instant,
    /// Nothing about the job can change any more.
    is_final: bool,
    /// Flink had not collected its metrics yet.
    lacked_metrics: bool,
}

#[derive(Default)]
struct Schedule(BTreeMap<String, Scanned>);

impl Schedule {
    /// New jobs first, of these the ones that are down, then the ones scanned longest ago.
    /// A job that changed state is due at once but gets no precedence: jobs that keep
    /// restarting would hold up the rest.
    fn due(&mut self, targets: Vec<ScanTarget>, now: Instant) -> Vec<ScanTarget> {
        self.0
            .retain(|jid, _| targets.iter().any(|target| target.jid == *jid));
        let mut due: Vec<ScanTarget> = targets
            .into_iter()
            .filter(|target| {
                self.0.get(&target.jid).is_none_or(|scanned| {
                    scanned.state != target.state
                        || scanned.lacked_metrics
                        || (!scanned.is_final && now.duration_since(scanned.at) >= SCAN_EVERY)
                })
            })
            .collect();
        due.sort_by_key(|target| {
            let at = self.0.get(&target.jid).map(|scanned| scanned.at);
            (at, target.state == "RUNNING")
        });
        due
    }

    /// Scans due jobs, several at the same time, until the budget is used up.
    fn round(
        &mut self,
        targets: Vec<ScanTarget>,
        budget: Duration,
        scan: impl Fn(&str) -> Result<LoadedJob, String> + Sync,
        found: &Sender<JobScan>,
    ) {
        let started = Instant::now();
        let due = self.due(targets, started).into_iter();
        let schedule = Mutex::new(self);
        let in_budget = due.take_while(|_| started.elapsed() < budget);
        at_once(in_budget, |target| {
            let loaded = scan(&target.jid);
            // After a failure the next job would most likely wait for the same timeout.
            let is_reachable = loaded.is_ok();
            let is_final = target.state == "FAILED"
                && loaded
                    .as_ref()
                    .is_ok_and(|job| matches!(job.exceptions, Some(Ok(_))));
            let is_unmeasured = loaded
                .as_ref()
                .is_ok_and(|job| job.detail.state == "RUNNING" && !is_measured(&job.detail));
            if let Ok(mut schedule) = schedule.lock() {
                // Once only: of some vertices Flink never reports the load. One that is down
                // has none.
                let lacked_metrics = is_unmeasured && !schedule.0.contains_key(&target.jid);
                schedule.record(target.clone(), is_final, Instant::now());
                if let Some(scanned) = schedule.0.get_mut(&target.jid) {
                    scanned.lacked_metrics = lacked_metrics;
                }
            }
            found.send(JobScan { target, loaded }).is_ok() && is_reachable
        });
    }

    fn record(&mut self, target: ScanTarget, is_final: bool, at: Instant) {
        self.0.insert(
            target.jid,
            Scanned {
                state: target.state,
                at,
                is_final,
                lacked_metrics: false,
            },
        );
    }
}

/// Send the jobs worth diagnosing at every refresh; without that the thread rests.
pub fn spawn_scanner(
    client: Client,
    interval: Duration,
) -> (Receiver<JobScan>, Sender<Vec<ScanTarget>>) {
    let (scan_tx, scan_rx) = mpsc::channel();
    let (target_tx, target_rx) = mpsc::channel::<Vec<ScanTarget>>();
    thread::spawn(move || {
        let mut schedule = Schedule::default();
        while let Ok(targets) = target_rx.recv() {
            let targets = target_rx.try_iter().last().unwrap_or(targets);
            let budget = match schedule.0.is_empty() {
                true => FIRST_ROUND,
                false => interval / SHARE_OF_INTERVAL,
            };
            schedule.round(targets, budget, |jid| client.scan_job(jid), &scan_tx);
        }
    });
    (scan_rx, target_tx)
}

pub struct NodeScan {
    pub started: Instant,
    pub loaded: Result<ClusterNodes, String>,
}

/// Send something at every refresh; the thread decides whether it is time to read the nodes
/// again. They take a request each and two more.
pub fn spawn_node_scanner(client: Client) -> (Receiver<NodeScan>, Sender<()>) {
    let (scan_tx, scan_rx) = mpsc::channel();
    let (request_tx, request_rx) = mpsc::channel::<()>();
    thread::spawn(move || {
        let mut rounds = 0;
        let mut rests_until = Instant::now();
        while request_rx.recv().is_ok() {
            while request_rx.try_recv().is_ok() {}
            if Instant::now() < rests_until {
                continue;
            }
            let started = Instant::now();
            let loaded = client.nodes();
            rounds += 1;
            rests_until = started + node_rest(rounds, started.elapsed());
            if scan_tx.send(NodeScan { started, loaded }).is_err() {
                return;
            }
        }
    });
    (scan_rx, request_tx)
}

/// From the start of one round to the start of the next. The second follows at once: Flink
/// collects metrics only once asked, so the first lacks them.
fn node_rest(rounds: u32, took: Duration) -> Duration {
    match rounds {
        1 => Duration::ZERO,
        _ => SCAN_EVERY.max(took * SHARE_OF_INTERVAL),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::JobDetail;

    /// More than are scanned at the same time.
    const JOBS: usize = 20;

    fn target(jid: &str, state: &str) -> ScanTarget {
        ScanTarget {
            jid: jid.into(),
            state: state.into(),
        }
    }

    #[test]
    fn scans_new_jobs_first_then_the_oldest() {
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut schedule = Schedule::default();
        schedule.record(target("recent", "RUNNING"), false, at(15));
        schedule.record(target("old", "RUNNING"), false, at(8));
        schedule.record(target("oldest", "RUNNING"), false, at(0));
        schedule.record(target("changed", "RUNNING"), false, at(19));
        schedule.record(target("failed", "FAILED"), true, at(0));

        let targets = vec![
            target("recent", "RUNNING"),
            target("old", "RUNNING"),
            target("oldest", "RUNNING"),
            target("changed", "RESTARTING"),
            target("failed", "FAILED"),
            target("new", "RUNNING"),
        ];
        let due: Vec<String> = schedule
            .due(targets, at(20))
            .into_iter()
            .map(|t| t.jid)
            .collect();

        assert_eq!(due, ["new", "oldest", "old", "changed"]);

        let new = vec![target("runs", "RUNNING"), target("down", "RESTARTING")];
        let due = Schedule::default().due(new, at(20));
        assert_eq!(due[0].jid, "down");
    }

    #[test]
    fn a_job_without_metrics_is_looked_at_once_more_at_once() {
        let mut schedule = Schedule::default();
        let without_metrics = |_: &str| {
            let mut loaded = loaded();
            loaded.detail.state = "RUNNING".into();
            loaded.detail.vertices.push(crate::api::Vertex {
                status: "RUNNING".into(),
                ..Default::default()
            });
            Ok(loaded)
        };
        let budget = Duration::from_secs(60);
        assert_eq!(scanned(&mut schedule, budget, without_metrics).len(), JOBS);
        assert_eq!(scanned(&mut schedule, budget, without_metrics).len(), JOBS);
        assert!(scanned(&mut schedule, budget, without_metrics).is_empty());
    }

    #[test]
    fn nodes_are_read_twice_at_the_start_and_then_take_a_quarter_of_the_time() {
        let secs = Duration::from_secs;
        assert_eq!(node_rest(1, secs(1)), Duration::ZERO);
        assert_eq!(node_rest(2, secs(1)), SCAN_EVERY);
        assert_eq!(node_rest(9, secs(5)), secs(20));
    }

    fn scanned(
        schedule: &mut Schedule,
        budget: Duration,
        scan: impl Fn(&str) -> Result<LoadedJob, String> + Sync,
    ) -> Vec<String> {
        let targets = (0..JOBS).map(|i| target(&i.to_string(), "RUNNING"));
        let (found_tx, found) = mpsc::channel();
        schedule.round(targets.collect(), budget, scan, &found_tx);
        found.try_iter().map(|scan| scan.target.jid).collect()
    }

    fn loaded() -> LoadedJob {
        LoadedJob {
            detail: JobDetail::default(),
            panel: None,
            checkpoints: None,
            checkpoint: None,
            page: None,
            exceptions: None,
        }
    }

    #[test]
    fn a_round_stops_at_its_budget_and_the_next_one_continues() {
        let mut schedule = Schedule::default();
        let slow = |_: &str| {
            thread::sleep(Duration::from_millis(200));
            Ok(loaded())
        };
        let budget = Duration::from_millis(100);

        let first = scanned(&mut schedule, budget, slow);
        assert!((2..JOBS).contains(&first.len()), "{first:?}");
        let second = scanned(&mut schedule, budget, slow);
        assert!(!second.is_empty());
        assert!(second.iter().all(|jid| !first.contains(jid)), "{second:?}");
    }

    #[test]
    fn a_failing_job_ends_the_round_but_not_the_turn_of_the_others() {
        let mut schedule = Schedule::default();
        let budget = Duration::from_secs(60);
        let fails = |_: &str| {
            thread::sleep(Duration::from_millis(50));
            Err("timed out".to_owned())
        };

        let first = scanned(&mut schedule, budget, fails);
        assert!(first.len() < JOBS, "{first:?}");
        let second = scanned(&mut schedule, budget, |_| Ok(loaded()));
        assert_eq!(first.len() + second.len(), JOBS);
    }

    #[test]
    fn forgets_jobs_that_are_gone() {
        let now = Instant::now();
        let mut schedule = Schedule::default();
        schedule.record(target("a", "FAILED"), true, now);

        assert!(schedule.due(Vec::new(), now).is_empty());
        assert_eq!(schedule.due(vec![target("a", "FAILED")], now).len(), 1);
    }
}
