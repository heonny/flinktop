//! The problems of all jobs and nodes in one list, from what the background scans found.

use std::cmp::Reverse;
use std::time::{Duration, Instant};

use crate::api::{Job, Node, is_diagnosed_state};
use crate::diagnosis::{ClusterDiagnosis, Diagnosis, Finding, NodeFinding, Problem, Severity};
use crate::{NodeCheck, ScannedJob};

#[derive(Debug, Clone, PartialEq)]
pub enum JobProblem {
    Found(Finding),
    /// It failed for good, and Flink kept no exception.
    FailedWithoutCause,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Origin {
    Job {
        jid: String,
        name: String,
        state: String,
        problem: JobProblem,
    },
    Node(NodeFinding),
}

impl Origin {
    pub fn label(&self) -> &str {
        match self {
            Self::Job { name, .. } => name,
            Self::Node(finding) => finding.node.label(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Item {
    pub origin: Origin,
    pub severity: Severity,
    /// How much longer it has to last to count as a problem. `None` once it does.
    pub wait: Option<Duration>,
}

impl Item {
    fn job(job: &Job, problem: JobProblem, wait: Option<Duration>) -> Self {
        Self {
            severity: match &problem {
                JobProblem::Found(finding) => finding.severity(),
                JobProblem::FailedWithoutCause => Severity::Critical,
            },
            origin: Origin::Job {
                jid: job.jid.clone(),
                name: job.name.clone(),
                state: job.state.clone(),
                problem,
            },
            wait,
        }
    }

    fn node(finding: &NodeFinding, wait: Option<Duration>) -> Self {
        Self {
            severity: finding.severity(),
            origin: Origin::Node(finding.clone()),
            wait,
        }
    }

    /// Confirmed ones come first, then the most severe.
    fn rank(&self) -> (bool, Reverse<Severity>) {
        (self.wait.is_some(), Reverse(self.severity))
    }

    /// The same problem of the same job or node, although its numbers may have changed.
    pub fn is_same(&self, other: &Self) -> bool {
        match (&self.origin, &other.origin) {
            (
                Origin::Job {
                    jid: a, problem: p, ..
                },
                Origin::Job {
                    jid: b, problem: q, ..
                },
            ) => {
                a == b
                    && match (p, q) {
                        (JobProblem::Found(p), JobProblem::Found(q)) => p.is_same_problem(q),
                        (p, q) => p == q,
                    }
            }
            (Origin::Node(a), Origin::Node(b)) => a.is_same_problem(b),
            _ => false,
        }
    }
}

#[derive(Debug, Default)]
pub struct Analysis {
    pub items: Vec<Item>,
    pub jobs: usize,
    pub jobs_checked: usize,
    /// `None` until they have been read.
    pub nodes: Option<NodeCheck>,
    pub watches_heartbeats: bool,
    /// The JobManager does not answer, so this is what was known before.
    pub is_outdated: bool,
    /// Jobs and nodes that something could not be read of.
    pub unclear: Vec<String>,
}

impl Analysis {
    pub fn new<'a>(
        jobs: impl Iterator<Item = (&'a Job, Option<&'a ScannedJob>)>,
        nodes: Option<&NodeCheck>,
        cluster: &ClusterDiagnosis,
        now: Instant,
    ) -> Self {
        let mut analysis = Self {
            nodes: nodes.cloned(),
            watches_heartbeats: matches!(nodes, Some(Ok(_))) && !cluster.heartbeats_judged,
            ..Self::default()
        };
        for (job, scan) in jobs.filter(|(job, _)| is_diagnosed_state(&job.state)) {
            analysis.jobs += 1;
            let Some(scan) = scan else {
                continue;
            };
            analysis.jobs_checked += 1;
            let diagnosis = scan.diagnosis.as_ref();
            // That a job which is down has no load needs no mention beside why it is down.
            let is_explained =
                |d: &Diagnosis| job.state != "RUNNING" && d.confirmed().next().is_some();
            let has_gap = |d: &Diagnosis| d.has_unread_parts() && !is_explained(d);
            if scan.is_failing || diagnosis.is_none_or(has_gap) {
                analysis.unclear.push(job.name.clone());
            }
            let Some(diagnosis) = diagnosis else {
                continue;
            };
            let found = |finding: &Finding| JobProblem::Found(finding.clone());
            analysis.items.extend(
                diagnosis
                    .confirmed()
                    .map(|finding| Item::job(job, found(finding), None)),
            );
            analysis.items.extend(
                diagnosis
                    .waiting(now)
                    .map(|(finding, wait)| Item::job(job, found(finding), Some(wait))),
            );
            // Without the exceptions nobody can say that there are none.
            if diagnosis.cause_unknown && diagnosis.exception_error.is_none() {
                let item = Item::job(job, JobProblem::FailedWithoutCause, None);
                analysis.items.push(item);
            }
        }
        if let Some(Ok(_)) = nodes {
            let labels = cluster.unmeasured.iter().map(Node::label);
            analysis.unclear.extend(labels.map(str::to_owned));
        }
        // What was found before the nodes could no longer be read still counts.
        let confirmed = cluster.confirmed().map(|f| Item::node(f, None));
        let waiting = cluster.waiting(now).map(|(f, w)| Item::node(f, Some(w)));
        analysis.items.extend(confirmed.chain(waiting));
        analysis.items.sort_by_key(Item::rank);
        analysis
    }

    pub fn problems(&self) -> impl Iterator<Item = &Item> {
        self.items.iter().filter(|item| item.wait.is_none())
    }

    /// Whether every job and node was looked at for as long as that takes.
    pub fn is_complete(&self) -> bool {
        self.jobs_checked == self.jobs
            && self.nodes.is_some()
            && !self.watches_heartbeats
            && !self.is_outdated
            && self.items.iter().all(|item| item.wait.is_none())
    }

    pub fn is_unclear(&self) -> bool {
        !self.unclear.is_empty() || matches!(self.nodes, Some(Err(_)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_confirmed_warning_ranks_above_a_severe_problem_that_may_pass() {
        let job = Job::default();
        let item = |severity, wait| Item {
            severity,
            ..Item::job(&job, JobProblem::FailedWithoutCause, wait)
        };
        let mut items = [
            item(Severity::Critical, Some(Duration::from_secs(9))),
            item(Severity::Warning, None),
            item(Severity::Critical, None),
        ];
        items.sort_by_key(Item::rank);
        let order = items.map(|item| (item.severity, item.wait.is_some()));
        assert_eq!(
            order,
            [
                (Severity::Critical, false),
                (Severity::Warning, false),
                (Severity::Critical, true),
            ]
        );
    }
}
