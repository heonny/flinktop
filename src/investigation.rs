//! Looks for the cause of one problem in logs and threads. That can take a while, so it runs
//! only when asked to, in a thread of its own.

pub mod log;
pub mod threads;

use std::io;
use std::sync::mpsc::{self, Receiver, SendError, Sender, TryRecvError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::analysis::{Item, JobProblem, Origin};
use crate::api::{Client, Node};
use crate::diagnosis::{Finding, NodeProblem};
use log::{LogClue, LogScope, Unusable};
use threads::ThreadClue;

const SAMPLES: u64 = 5;
const BETWEEN_SAMPLES: Duration = Duration::from_millis(300);

#[derive(Debug, Clone, PartialEq)]
pub enum Task {
    /// The clock of the cluster, to find the time in its logs, and which nodes it has.
    Cluster,
    Log(Node),
    BusiestSubtask,
    Threads,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Trouble {
    /// The TaskManager is no longer there, and its log with it.
    Gone,
    /// No subtask runs at the moment.
    NotRunning,
    UnknownClock,
    /// The JobManager answered none of the first questions.
    NoAnswer,
    Unusable(Unusable),
    Error(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum StepState {
    Waiting,
    Running {
        since: Instant,
        done: u64,
        /// `None` while the size is not known.
        total: Option<u64>,
    },
    Done,
    Failed(Trouble),
    /// Stopped by the user, or pointless after another step failed.
    Skipped,
}

#[derive(Debug)]
pub struct Step {
    pub task: Task,
    pub state: StepState,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Clue {
    Log(Node, LogClue),
    Threads(ThreadClue),
}

/// Where to look for more about a problem.
#[derive(Debug, Clone, PartialEq)]
pub enum Plan {
    Logs {
        scope: LogScope,
        /// Whose log to read besides the JobManager's.
        taskmanager: Option<String>,
    },
    Threads {
        jid: String,
        vertex: String,
    },
}

/// How far the clock of this machine may be behind that of the cluster.
const CLOCK_DIFFERENCE_MS: i64 = 60 * 1000;

impl Plan {
    /// `None` when logs and threads can tell no more. `ended` is when the job did.
    pub fn new(item: &Item, ended: Option<i64>) -> Option<Self> {
        let logs = |jid: Option<&String>, taskmanager: Option<&String>, at, until| Self::Logs {
            scope: LogScope {
                jid: jid.cloned(),
                taskmanager: taskmanager.cloned(),
                at,
                until,
                known: None,
                known_root: None,
            },
            taskmanager: taskmanager.cloned(),
        };
        match &item.origin {
            Origin::Job { jid, problem, .. } => match problem {
                JobProblem::FailedWithoutCause => {
                    let ended = ended?;
                    Some(logs(Some(jid), None, ended, ended))
                }
                JobProblem::Found(Finding::Failure(failure)) => Some(Self::Logs {
                    scope: LogScope {
                        jid: Some(jid.clone()),
                        taskmanager: failure.taskmanager.clone(),
                        at: failure.at,
                        until: failure.at,
                        known: Some(failure.cause),
                        known_root: Some(failure.root.clone()),
                    },
                    taskmanager: failure.taskmanager.clone(),
                }),
                JobProblem::Found(Finding::CheckpointsFailing(failing)) => {
                    Some(logs(Some(jid), None, failing.at, failing.at))
                }
                JobProblem::Found(Finding::Bottleneck(bottleneck)) => Some(Self::Threads {
                    jid: jid.clone(),
                    vertex: bottleneck.vertex.id.clone(),
                }),
                JobProblem::Found(_) => None,
            },
            Origin::Node(finding) => match (&finding.problem, &finding.node) {
                (NodeProblem::HeartbeatLate { silent }, Node::TaskManager(id)) => {
                    let now = epoch_ms_before(Duration::ZERO);
                    Some(logs(None, Some(id), epoch_ms_before(*silent), now))
                }
                (NodeProblem::TaskManagerLost { id, ago }, _) => {
                    let at = epoch_ms_before(*ago);
                    Some(logs(None, Some(id), at, at + CLOCK_DIFFERENCE_MS))
                }
                _ => None,
            },
        }
    }

    fn tasks(&self) -> Vec<Task> {
        match self {
            Self::Logs { taskmanager, .. } => {
                let taskmanager = taskmanager.iter().cloned().map(Node::TaskManager);
                let nodes = std::iter::once(Node::JobManager).chain(taskmanager);
                std::iter::once(Task::Cluster)
                    .chain(nodes.map(Task::Log))
                    .collect()
            }
            Self::Threads { .. } => vec![Task::BusiestSubtask, Task::Threads],
        }
    }
}

/// By the clock of this machine, by which the age was measured as well.
fn epoch_ms_before(ago: Duration) -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let ms = now.unwrap_or_default().saturating_sub(ago).as_millis();
    i64::try_from(ms).unwrap_or(i64::MAX)
}

enum Event {
    Began(usize),
    Progress(usize, u64, Option<u64>),
    Ended(usize, Vec<Clue>, Option<Trouble>),
}

pub struct Investigation {
    pub item: Item,
    pub plan: Plan,
    /// When it ended, or began while it runs.
    pub updated: Instant,
    pub steps: Vec<Step>,
    pub clues: Vec<Clue>,
    /// `None` once it is over. Dropping it ends the thread at its next message.
    events: Option<Receiver<Event>>,
}

impl Investigation {
    pub fn start(item: Item, plan: Plan, client: Client) -> Self {
        let (tx, rx) = mpsc::channel();
        let steps = plan.tasks();
        let mut investigation = Self::new(item, plan.clone());
        investigation.events = Some(rx);
        // It fails when nobody waits for the outcome any more.
        thread::spawn(move || Worker { client, tx, steps }.run(&plan));
        investigation
    }

    fn new(item: Item, plan: Plan) -> Self {
        let waiting = |task| Step {
            task,
            state: StepState::Waiting,
        };
        Self {
            item,
            steps: plan.tasks().into_iter().map(waiting).collect(),
            clues: Vec::new(),
            plan,
            updated: Instant::now(),
            events: None,
        }
    }

    pub fn is_running(&self) -> bool {
        self.events.is_some()
    }

    pub fn poll(&mut self) {
        loop {
            let Some(events) = &self.events else {
                return;
            };
            match events.try_recv() {
                Ok(event) => self.apply(event),
                Err(TryRecvError::Empty) => return,
                Err(TryRecvError::Disconnected) => self.stop(),
            }
        }
    }

    /// Keeps what was found so far.
    pub fn stop(&mut self) {
        self.events = None;
        self.updated = Instant::now();
        for step in &mut self.steps {
            if matches!(step.state, StepState::Waiting | StepState::Running { .. }) {
                step.state = StepState::Skipped;
            }
        }
    }

    fn apply(&mut self, event: Event) {
        match event {
            Event::Began(step) => {
                self.steps[step].state = StepState::Running {
                    since: Instant::now(),
                    done: 0,
                    total: None,
                }
            }
            Event::Progress(step, read, size) => {
                if let StepState::Running { done, total, .. } = &mut self.steps[step].state {
                    (*done, *total) = (read, size);
                }
            }
            Event::Ended(step, clues, trouble) => {
                self.steps[step].state = trouble.map_or(StepState::Done, StepState::Failed);
                self.clues.extend(clues);
            }
        }
    }

    /// Whether each step that began came to an end by itself.
    pub fn is_complete(&self) -> bool {
        self.steps.iter().all(|step| step.state == StepState::Done)
    }
}

struct Worker {
    client: Client,
    tx: Sender<Event>,
    steps: Vec<Task>,
}

type Abandoned = SendError<Event>;

impl Worker {
    fn run(&self, plan: &Plan) -> Result<(), Abandoned> {
        match plan {
            Plan::Logs { scope, .. } => self.search_logs(scope),
            Plan::Threads { jid, vertex } => self.sample_threads(jid, vertex),
        }
    }

    fn search_logs(&self, scope: &LogScope) -> Result<(), Abandoned> {
        self.tx.send(Event::Began(0))?;
        let config = self.client.cluster_config();
        let Some(utc_offset) = config.utc_offset else {
            let trouble = match config.options {
                Some(_) => Trouble::UnknownClock,
                None => Trouble::NoAnswer,
            };
            return self.fail(0, trouble);
        };
        self.tx.send(Event::Ended(0, Vec::new(), None))?;
        for (index, task) in self.steps.iter().enumerate() {
            let Task::Log(node) = task else {
                continue;
            };
            self.tx.send(Event::Began(index))?;
            let is_gone = matches!(node, Node::TaskManager(id)
                if !config.taskmanagers.is_empty() && config.taskmanagers.iter().all(|t| t.id != *id));
            if is_gone {
                self.fail(index, Trouble::Gone)?;
                continue;
            }
            let read = self
                .client
                .read_log(node, |read, size| self.progress(index, read, size));
            let ended = match read {
                Ok(text) => {
                    let (clues, unusable) = log::search(&text, node, scope, utc_offset);
                    let of_node = |clue| Clue::Log(node.clone(), clue);
                    let clues = clues.into_iter().map(of_node).collect();
                    Event::Ended(index, clues, unusable.map(Trouble::Unusable))
                }
                Err(error) => {
                    let error = Trouble::Error(crate::api::log_error(node, &error));
                    Event::Ended(index, Vec::new(), Some(error))
                }
            };
            self.tx.send(ended)?;
        }
        Ok(())
    }

    fn sample_threads(&self, jid: &str, vertex: &str) -> Result<(), Abandoned> {
        let error = |error: anyhow::Error| Trouble::Error(format!("{error:#}"));
        self.tx.send(Event::Began(0))?;
        let subtask = match self.client.busiest_subtask(jid, vertex) {
            Ok(Some(subtask)) => subtask,
            Ok(None) => return self.fail(0, Trouble::NotRunning),
            Err(e) => return self.fail(0, error(e)),
        };
        self.tx.send(Event::Ended(0, Vec::new(), None))?;

        self.tx.send(Event::Began(1))?;
        let mut dumps = Vec::new();
        for done in 0..SAMPLES {
            self.tx.send(Event::Progress(1, done, Some(SAMPLES)))?;
            if done > 0 {
                thread::sleep(BETWEEN_SAMPLES);
            }
            match self.client.threads(&subtask.taskmanager) {
                Ok(threads) => dumps.push(threads),
                Err(e) => return self.fail(1, error(e)),
            }
        }
        let clue = Clue::Threads(threads::summarize(&dumps, &subtask.thread));
        self.tx.send(Event::Ended(1, vec![clue], None))
    }

    fn fail(&self, step: usize, trouble: Trouble) -> Result<(), Abandoned> {
        self.tx.send(Event::Ended(step, Vec::new(), Some(trouble)))
    }

    /// Fails when nobody waits for the outcome any more, which ends the download.
    fn progress(&self, step: usize, read: u64, size: Option<u64>) -> io::Result<()> {
        self.tx
            .send(Event::Progress(step, read, size))
            .map_err(|_| io::Error::other("stopped"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::serve;
    use crate::diagnosis::{Failure, FailureCause, NodeFinding, Severity};

    fn item(problem: Finding) -> Item {
        Item {
            origin: Origin::Job {
                jid: "j".into(),
                name: "orders".into(),
                state: "RESTARTING".into(),
                problem: JobProblem::Found(problem),
            },
            severity: Severity::Critical,
            wait: None,
        }
    }

    fn failure(taskmanager: &str) -> Item {
        item(Finding::Failure(Failure {
            cause: FailureCause::Other,
            count: 1,
            repeating: false,
            job_is_down: true,
            age_ms: 0,
            // 2026-12-28 07:00:00 UTC
            at: 1_798_441_200_000,
            root: "x.Bad: record".into(),
            task: None,
            endpoint: None,
            taskmanager: Some(taskmanager.into()),
            suspect_machine: false,
        }))
    }

    fn finished(item: Item, client: Client) -> Investigation {
        let plan = Plan::new(&item, None).unwrap();
        let mut investigation = Investigation::start(item, plan, client);
        let deadline = Instant::now() + Duration::from_secs(10);
        while investigation.is_running() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
            investigation.poll();
        }
        assert!(!investigation.is_running());
        investigation
    }

    const FINE: &str = "2026-12-28 15:00:00,000 INFO  a.B [] - fine\n\
                        2026-12-28 15:59:50,000 INFO  a.B [] - fine\n";
    const CLUSTER: [(&str, &str); 3] = [
        ("/jobmanager/config", "[]"),
        ("/taskmanagers", r#"{"taskmanagers":[{"id":"tm"}]}"#),
        ("/config", r#"{"timezone-offset":32400000}"#),
    ];

    #[test]
    fn finds_the_reason_in_the_log_of_the_cluster_in_another_time_zone() {
        const LOG: &str = "2026-12-28 15:00:00,000 INFO  a.B [] - fine\n2026-12-28 15:59:50,000 ERROR a.B [] - Write failed\njava.io.IOException: No space left on device\n";
        let client = serve(&[
            CLUSTER[0],
            CLUSTER[1],
            CLUSTER[2],
            ("/jobmanager/log", FINE),
            ("/taskmanagers/tm/log", LOG),
        ]);
        let investigation = finished(failure("tm"), client);
        assert!(investigation.is_complete(), "{:?}", investigation.steps);
        let [Clue::Log(node, clue)] = &investigation.clues[..] else {
            panic!("{:?}", investigation.clues);
        };
        assert_eq!(*node, Node::TaskManager("tm".into()));
        assert_eq!(clue.reason, Some(log::Reason::DiskFull));
    }

    #[test]
    fn says_that_a_log_is_gone_and_reads_the_other() {
        let client = serve(&[
            CLUSTER[0],
            CLUSTER[1],
            CLUSTER[2],
            ("/jobmanager/log", FINE),
        ]);
        let investigation = finished(failure("old"), client);
        let states: Vec<_> = investigation.steps.iter().map(|s| &s.state).collect();
        let gone = StepState::Failed(Trouble::Gone);
        assert_eq!(states, [&StepState::Done, &StepState::Done, &gone]);
    }

    #[test]
    fn stopping_keeps_what_was_found() {
        let item = failure("tm");
        let plan = Plan::new(&item, None).unwrap();
        let mut investigation = Investigation::new(item, plan);
        let (_tx, rx) = mpsc::channel();
        investigation.events = Some(rx);
        investigation.apply(Event::Ended(0, Vec::new(), None));
        investigation.apply(Event::Began(1));
        investigation.apply(Event::Progress(1, 3, Some(9)));
        let began = investigation.updated;
        investigation.stop();
        assert!(investigation.updated > began, "kept from the end on");
        let states: Vec<_> = investigation.steps.iter().map(|s| &s.state).collect();
        use StepState::{Done, Skipped};
        assert_eq!(states, [&Done, &Skipped, &Skipped]);
        assert!(!investigation.is_running() && !investigation.is_complete());
    }

    #[test]
    fn offers_to_look_only_where_there_is_more_to_find() {
        let back_to_back = item(Finding::CheckpointsBackToBack {
            average_ms: 9,
            interval_ms: 10,
        });
        assert_eq!(Plan::new(&back_to_back, None), None);

        let logs_for = |node: Node, problem| {
            let item = Item {
                origin: Origin::Node(NodeFinding { node, problem }),
                severity: Severity::Warning,
                wait: None,
            };
            match Plan::new(&item, None) {
                Some(Plan::Logs { scope, .. }) => scope,
                other => panic!("expected logs, not {other:?}"),
            }
        };
        let minute = Duration::from_secs(60);
        let is_about = |ms: i64, ago| (epoch_ms_before(ago) - ms).abs() < 5_000;
        let lost = NodeProblem::TaskManagerLost {
            id: "old".into(),
            ago: minute,
        };
        let scope = logs_for(Node::JobManager, lost);
        assert_eq!(scope.taskmanager.as_deref(), Some("old"));
        assert!(is_about(scope.at, minute));
        assert_eq!(scope.until, scope.at + CLOCK_DIFFERENCE_MS);

        let silent = NodeProblem::HeartbeatLate { silent: minute };
        let scope = logs_for(Node::TaskManager("tm".into()), silent);
        assert!(is_about(scope.at, minute) && is_about(scope.until, Duration::ZERO));
    }
}
