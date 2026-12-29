//! Requests that change the cluster, apart from `api::Client`, which can only read. They
//! exist only with `--allow-actions`. `docs/design/actions.ko.md` numbers the requirements.

pub mod confirm;
pub mod desk;

use std::collections::BTreeMap;
use std::thread;
use std::time::Duration;

use rustls::crypto::aws_lc_rs;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use ureq::tls::TlsConfig;

use confirm::Confirmed;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Checkpoint,
    Savepoint,
    Rescale,
    Stop,
    Cancel,
}

impl Action {
    /// In the order of the menu, the least harmful first.
    pub const ALL: [Self; 5] = [
        Self::Checkpoint,
        Self::Savepoint,
        Self::Rescale,
        Self::Stop,
        Self::Cancel,
    ];

    pub fn title(self) -> &'static str {
        match self {
            Self::Checkpoint => "Trigger a checkpoint",
            Self::Savepoint => "Take a savepoint",
            Self::Rescale => "Change the parallelism",
            Self::Stop => "Stop with savepoint",
            Self::Cancel => "Cancel without savepoint",
        }
    }

    pub fn noun(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoint",
            Self::Savepoint => "savepoint",
            Self::Stop => "stop with savepoint",
            Self::Rescale => "rescale",
            Self::Cancel => "cancel",
        }
    }

    /// Whether Flink takes an id with the request, by which it can be asked about.
    pub fn has_id(self) -> bool {
        !matches!(self, Self::Rescale | Self::Cancel)
    }
}

/// The job an action is for, as it was when the menu opened. In application mode, jobs of
/// different clusters can share an id, so the id alone does not tell them apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub jid: String,
    pub name: String,
    pub start_time: i64,
}

/// What the confirmation tells about the job. Read again right before the request, which is
/// sent only if it `is_as_shown`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Facts {
    pub target: Target,
    pub state: String,
    pub job_type: String,
    /// `Err` when it could not be read, `Ok(None)` when none is configured.
    pub cluster_id: Result<Option<String>, String>,
    /// `None` when the job takes no checkpoints.
    pub tolerable_failures: Option<i64>,
    /// Where the cluster puts savepoints. `Err` when it could not be read, `Ok(None)` when
    /// it is not set.
    pub savepoint_dir: Result<Option<String>, String>,
    /// `Err` when they could not be read.
    pub snapshots: Result<Snapshots, String>,
    /// Whether the cluster lets its web page stop jobs. The REST API of Flink 2.0 and 2.3
    /// stops them all the same.
    pub allows_stop: Result<bool, String>,
    /// Whether canceling leaves the checkpoints in place. `None` when it is unknown.
    pub keeps_checkpoints: Option<bool>,
    /// Read for a rescale only. `Ok(None)` where the cluster cannot do that.
    pub vertices: Result<Option<Vec<Vertex>>, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Vertex {
    pub id: String,
    pub name: String,
    pub parallelism: i64,
    pub max_parallelism: i64,
    pub bounds: Bounds,
}

/// Between which Flink picks the parallelism, by the slots there are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Bounds {
    pub lower_bound: i64,
    pub upper_bound: i64,
}

/// The new upper bound of a vertex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wanted {
    pub id: String,
    pub parallelism: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Requirement {
    parallelism: Bounds,
}

/// By vertex id. Flink takes them only for all vertices at once.
type Requirements = BTreeMap<String, Requirement>;

fn requirements(facts: &Facts, wanted: &[Wanted]) -> Requirements {
    let vertices = facts.vertices.iter().flatten().flatten();
    let of_vertex = |vertex: &Vertex| {
        let mut bounds = vertex.bounds;
        if let Some(wanted) = wanted.iter().find(|w| w.id == vertex.id) {
            bounds.upper_bound = wanted.parallelism;
            bounds.lower_bound = bounds.lower_bound.min(wanted.parallelism);
        }
        let parallelism = bounds;
        (vertex.id.clone(), Requirement { parallelism })
    };
    vertices.map(of_vertex).collect()
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshots {
    /// Savepoints being taken now, whoever asked for them.
    pub running_savepoints: usize,
    /// Flink lists only its latest checkpoints, but counts all. One that runs unlisted may be
    /// a savepoint.
    pub has_unlisted: bool,
    /// The savepoint or retained checkpoint the job started from last.
    pub restored_from: Option<String>,
    pub latest_checkpoint: Option<Checkpoint>,
}

/// A completed one, not a savepoint.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Checkpoint {
    pub id: u64,
    /// By the JobManager's clock.
    pub age_ms: Option<i64>,
    /// `None` when it is only in the JobManager's memory.
    pub path: Option<String>,
}

impl Facts {
    /// Whether a question about `shown` still holds. The latest checkpoint changes every few
    /// seconds, and the state of a failing job as often, as does what it was restored from.
    /// None of that alone asks again.
    pub fn is_as_shown(&self, shown: &Self, action: Action) -> bool {
        let settle = |facts: &Self| {
            let mut facts = facts.clone();
            if action == Action::Cancel {
                facts.state.clear();
            } else {
                facts.keeps_checkpoints = None;
            }
            let has_checkpoint_shown = matches!(action, Action::Cancel | Action::Rescale);
            if let Ok(snapshots) = &mut facts.snapshots {
                if has_checkpoint_shown {
                    snapshots.restored_from = snapshots.restored_from.take().map(|_| String::new());
                }
                let latest = snapshots.latest_checkpoint.take();
                snapshots.latest_checkpoint =
                    latest
                        .filter(|_| has_checkpoint_shown)
                        .map(|latest| Checkpoint {
                            path: latest.path.map(|_| String::new()),
                            ..Checkpoint::default()
                        });
            }
            facts
        };
        settle(self) == settle(shown)
    }

    /// Why the action cannot be offered.
    pub fn refusal(&self, action: Action) -> Option<String> {
        if matches!(action, Action::Stop | Action::Cancel) {
            match &self.allows_stop {
                Ok(true) => {}
                Ok(false) => {
                    return Some(
                        "The cluster does not allow it: web.cancel.enable is false.".into(),
                    );
                }
                Err(error) => {
                    return Some(format!(
                        "Could not read whether the cluster allows it. {error}"
                    ));
                }
            }
        }
        let taken = match action {
            Action::Checkpoint => "checkpoint",
            Action::Savepoint | Action::Stop => "savepoint",
            Action::Rescale => return self.refusal_to_rescale(),
            Action::Cancel => {
                let is_over = matches!(
                    self.state.as_str(),
                    "FINISHED" | "FAILED" | "CANCELED" | "CANCELLING" | "SUSPENDED"
                );
                return is_over.then(|| format!("The job is already {}.", self.state));
            }
        };
        if self.job_type != "STREAMING" {
            return Some(format!("Only a streaming job takes {taken}s."));
        }
        if self.state != "RUNNING" {
            return Some(format!(
                "The job is {}. Only a RUNNING job can take a {taken}.",
                self.state
            ));
        }
        match (action, &self.savepoint_dir) {
            (Action::Cancel | Action::Rescale, _) => None,
            (Action::Checkpoint, _) => self
                .tolerable_failures
                .is_none()
                .then(|| "Checkpoints are off for this job.".into()),
            (Action::Savepoint | Action::Stop, Ok(Some(_))) => None,
            (Action::Savepoint | Action::Stop, Ok(None)) => Some(
                "The cluster has no directory for savepoints. Set \
                 execution.checkpointing.savepoint-dir in its configuration."
                    .into(),
            ),
            (Action::Savepoint | Action::Stop, Err(error)) => Some(format!(
                "Could not read where the cluster puts savepoints. {error}"
            )),
        }
    }
}

impl Facts {
    fn refusal_to_rescale(&self) -> Option<String> {
        if self.job_type != "STREAMING" {
            return Some("Only a streaming job is rescaled.".into());
        }
        if self.state != "RUNNING" {
            return Some(format!(
                "The job is {}. Only a RUNNING job is rescaled.",
                self.state
            ));
        }
        match &self.vertices {
            Err(error) => {
                return Some(format!("Could not read what the job may use. {error}"));
            }
            Ok(None) => {
                return Some(
                    "The cluster does not offer it. It needs the Adaptive Scheduler, and \
                     web.rescale.enable not set to false."
                        .into(),
                );
            }
            Ok(Some(_)) => {}
        }
        // Flink 2.0 and 2.3 rescale such a job all the same, without its state.
        self.tolerable_failures.is_none().then(|| {
            "Checkpoints are off for this job, so it would start again without its state.".into()
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    Sending,
    Running,
    /// Whether Flink received or finished it cannot be told. Never shown as a failure.
    Unknown(String),
    /// The savepoint of a stop is there, but the job was not seen to have finished. It stays
    /// so when the cluster shuts down with the job, as in application mode.
    Saved {
        location: String,
        job_state: String,
    },
    /// Flink took the new parallelism, but the job does not have it yet. That can last until
    /// there are more slots.
    Waiting(String),
    Succeeded(String),
    Failed {
        cause: String,
        job_state: String,
    },
    /// Flink, or something in front of it, refused the request, so nothing happened.
    Rejected {
        why: String,
        job_state: String,
    },
}

impl Progress {
    pub fn is_final(&self) -> bool {
        matches!(
            self,
            Self::Succeeded(_) | Self::Failed { .. } | Self::Rejected { .. }
        )
    }
}

/// Fields are required here, unlike in `api`: an action must not go ahead on a default.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct JobAnswer {
    name: String,
    state: String,
    start_time: i64,
    job_type: String,
    now: Option<i64>,
}

/// Apart from `JobAnswer`, so that no other action depends on it.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct RunningJobAnswer {
    name: String,
    state: String,
    start_time: i64,
    vertices: Vec<VertexAnswer>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VertexAnswer {
    id: String,
    name: String,
    parallelism: i64,
    max_parallelism: i64,
    status: String,
}

#[derive(Deserialize)]
struct CheckpointConfigAnswer {
    interval: i64,
    tolerable_failed_checkpoints: i64,
    externalization: Option<ExternalizationAnswer>,
}

#[derive(Deserialize)]
struct ExternalizationAnswer {
    enabled: bool,
    delete_on_cancellation: bool,
}

#[derive(Deserialize)]
struct WebAnswer {
    features: Features,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Features {
    web_cancel: bool,
    #[serde(default)]
    web_rescale: bool,
}

#[derive(Deserialize)]
struct CheckpointsAnswer {
    counts: CountsAnswer,
    history: Vec<CheckpointAnswer>,
    latest: Option<LatestAnswer>,
}

#[derive(Deserialize)]
struct CountsAnswer {
    in_progress: usize,
}

#[derive(Deserialize)]
struct LatestAnswer {
    restored: Option<RestoredAnswer>,
    completed: Option<CompletedAnswer>,
}

#[derive(Deserialize)]
struct CompletedAnswer {
    id: u64,
    latest_ack_timestamp: i64,
    external_path: Option<String>,
}

#[derive(Deserialize)]
struct RestoredAnswer {
    external_path: Option<String>,
}

#[derive(Deserialize)]
struct CheckpointAnswer {
    is_savepoint: bool,
    status: String,
}

#[derive(Deserialize)]
struct OptionAnswer {
    key: String,
    value: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Accepted {
    request_id: String,
}

#[derive(Deserialize)]
struct StatusAnswer {
    status: StatusId,
    operation: Option<Operation>,
}

#[derive(Deserialize)]
struct StatusId {
    id: String,
}

#[derive(Deserialize)]
struct Operation {
    #[serde(rename = "checkpointId")]
    checkpoint_id: Option<u64>,
    /// Of a savepoint.
    location: Option<String>,
    /// Spelled this way for a checkpoint (seen on 2.0 and 2.3), and `failure-cause` for a
    /// savepoint.
    #[serde(rename = "failureCause", alias = "failure-cause")]
    failure: Option<FailureCause>,
}

#[derive(Deserialize)]
struct FailureCause {
    class: Option<String>,
    #[serde(rename = "stack-trace")]
    stack_trace: Option<String>,
}

#[derive(Clone)]
pub struct Actions {
    agent: ureq::Agent,
    base_url: String,
    /// Between two questions about the state of an action, at first.
    pause: Duration,
}

impl Actions {
    pub fn new(base_url: &str, timeout: Duration, tls: TlsConfig) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            .tls_config(tls)
            .https_only(base_url.to_ascii_lowercase().starts_with("https://"))
            // A request must reach the address the user confirmed, and only once. By
            // default ureq follows redirects and takes a proxy from the environment.
            .max_redirects(0)
            .proxy(None)
            .max_idle_connections(0)
            // The answer to a refused request says why.
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            agent,
            base_url: base_url.trim_end_matches('/').to_owned(),
            pause: Duration::from_secs(1),
        }
    }

    pub fn facts(&self, jid: &str, action: Action) -> Result<Facts, String> {
        if jid.is_empty() || !jid.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("{jid:?} is not a job id"));
        }
        let job: JobAnswer = self.read(&format!("/jobs/{jid}"))?;
        let (tolerable_failures, keeps_checkpoints) =
            match self.get(&format!("/jobs/{jid}/checkpoints/config"))? {
                // Flink's answer for a job without a checkpoint coordinator.
                (404, _) => (None, None),
                answer => {
                    let config: CheckpointConfigAnswer = parse(answer)?;
                    let is_on = config.interval > 0 && config.interval != i64::MAX;
                    (
                        is_on.then_some(config.tolerable_failed_checkpoints),
                        config
                            .externalization
                            .map(|kept| kept.enabled && !kept.delete_on_cancellation),
                    )
                }
            };
        let snapshots = self.snapshots(jid, job.now);
        let options = self
            .read::<Vec<OptionAnswer>>("/jobmanager/config")
            .map(|options| options.into_iter().map(|o| (o.key, o.value)).collect());
        let features = self.read::<WebAnswer>("/config").map(|web| web.features);
        let vertices = match &features {
            _ if action != Action::Rescale => Ok(None),
            Ok(features) if features.web_rescale => self.vertices(jid).map(Some),
            Ok(_) => Ok(None),
            Err(error) => Err(error.clone()),
        };
        Ok(Facts {
            target: Target {
                jid: jid.to_owned(),
                name: job.name,
                start_time: job.start_time,
            },
            state: job.state,
            job_type: job.job_type,
            cluster_id: options.as_ref().map(cluster_id).map_err(String::clone),
            tolerable_failures,
            savepoint_dir: options.as_ref().map(savepoint_dir).map_err(String::clone),
            snapshots,
            allows_stop: features.map(|features| features.web_cancel),
            keeps_checkpoints,
            vertices,
        })
    }

    fn vertices(&self, jid: &str) -> Result<Vec<Vertex>, String> {
        let job: RunningJobAnswer = self.read(&format!("/jobs/{jid}"))?;
        let mut bounds = self.requirements(jid)?;
        let vertices = job.vertices.into_iter().map(|vertex| {
            Some(Vertex {
                bounds: bounds.remove(&vertex.id)?.parallelism,
                id: vertex.id,
                name: vertex.name,
                parallelism: vertex.parallelism,
                max_parallelism: vertex.max_parallelism,
            })
        });
        let vertices = vertices.collect::<Option<Vec<_>>>();
        vertices
            .filter(|vertices| bounds.is_empty() && !vertices.is_empty())
            .ok_or_else(|| "Flink does not name the same vertices twice".into())
    }

    fn requirements(&self, jid: &str) -> Result<Requirements, String> {
        self.read(&format!("/jobs/{jid}/resource-requirements"))
    }

    fn snapshots(&self, jid: &str, now: Option<i64>) -> Result<Snapshots, String> {
        match self.get(&format!("/jobs/{jid}/checkpoints"))? {
            // A job without a checkpoint coordinator.
            (404, _) => Ok(Snapshots::default()),
            answer => {
                let CheckpointsAnswer {
                    counts,
                    history,
                    latest,
                } = parse(answer)?;
                let running = || history.iter().filter(|c| c.status == "IN_PROGRESS");
                let (restored, completed) =
                    latest.map_or((None, None), |latest| (latest.restored, latest.completed));
                // Flink puts `<checkpoint-not-externally-addressable>` for what is not in a file.
                let in_a_file = |path: &String| path.contains('/');
                Ok(Snapshots {
                    running_savepoints: running().filter(|c| c.is_savepoint).count(),
                    has_unlisted: counts.in_progress > running().count(),
                    restored_from: restored
                        .and_then(|restored| restored.external_path)
                        .filter(in_a_file),
                    latest_checkpoint: completed.map(|completed| Checkpoint {
                        id: completed.id,
                        age_ms: now.map(|now| (now - completed.latest_ack_timestamp).max(0)),
                        path: completed.external_path.filter(in_a_file),
                    }),
                })
            }
        }
    }

    /// Sends the request once, then asks how it went until that is certain or `report`
    /// returns false.
    pub fn run(&self, confirmed: &Confirmed, report: impl Fn(Progress) -> bool) {
        let sent = self.send(confirmed);
        let accepted = sent == Progress::Running;
        if !report(sent.clone()) || sent.is_final() {
            return;
        }
        let mut saved: Option<String> = None;
        for attempt in 0.. {
            thread::sleep(self.pause * pause_factor(attempt));
            let progress = match &saved {
                // Asked for no more: a cluster that shuts down with the job answers once.
                Some(location) => self.stopped(confirmed.target(), location),
                None if confirmed.action() == Action::Cancel => {
                    self.canceled(confirmed.target(), accepted && attempt < 10)
                }
                None if confirmed.action() == Action::Rescale => {
                    // Flink took 60 s to settle for fewer slots than asked for.
                    self.rescaled(confirmed, accepted, attempt < 16)
                }
                None => self.ask(confirmed, accepted),
            };
            if let Progress::Saved { location, .. } = &progress {
                saved = Some(location.clone());
            }
            let is_final = progress.is_final();
            if !report(progress) || is_final {
                return;
            }
        }
    }

    fn ask(&self, confirmed: &Confirmed, accepted: bool) -> Progress {
        let jid = &confirmed.target().jid;
        let path = status_path(confirmed.action(), jid, confirmed.trigger_id());
        match self.get(&path) {
            Ok((200, body)) => match self.outcome(confirmed.action(), confirmed.target(), &body) {
                Progress::Running
                    if confirmed.action() == Action::Stop
                        && self.has_only_failed_tasks(confirmed.target()) =>
                {
                    Progress::Waiting(
                        "tasks have failed, and the job processes nothing until the \
                         savepoint times out or the job is canceled"
                            .into(),
                    )
                }
                progress => progress,
            },
            // Also the answer of a JobManager that took over and never heard of it.
            Ok((404, _)) if accepted => {
                Progress::Unknown("Flink no longer knows this request".into())
            }
            Ok((404, _)) => Progress::Unknown("Flink does not know this request".into()),
            Ok((status, _)) => Progress::Unknown(format!("Flink answered {status}")),
            Err(error) => Progress::Unknown(error),
        }
    }

    /// With the Adaptive Scheduler of Flink 1.20.0 and 2.0, a job that loses a TaskManager
    /// while it stops goes on as RUNNING, and its savepoint as in progress, until
    /// `execution.checkpointing.timeout`. Then the job starts again.
    fn has_only_failed_tasks(&self, target: &Target) -> bool {
        let job = self.read::<RunningJobAnswer>(&format!("/jobs/{}", target.jid));
        job.is_ok_and(|job| {
            let has = |status| job.vertices.iter().any(|v| v.status == status);
            // A bounded source may have finished before.
            let is_over =
                |v: &VertexAnswer| matches!(v.status.as_str(), "FAILED" | "FINISHED" | "CANCELED");
            job.name == target.name
                && job.start_time == target.start_time
                && job.state == "RUNNING"
                && has("FAILED")
                && job.vertices.iter().all(is_over)
        })
    }

    /// A rescale has no id to ask about, only what the job may use and what it does.
    fn rescaled(&self, confirmed: &Confirmed, accepted: bool, is_recent: bool) -> Progress {
        let target = confirmed.target();
        let job = match self.read::<RunningJobAnswer>(&format!("/jobs/{}", target.jid)) {
            Ok(job) if job.name == target.name && job.start_time == target.start_time => job,
            Ok(_) => return Progress::Unknown("the job, as it was, is no longer seen".into()),
            Err(error) => return Progress::Unknown(error),
        };
        let ended = |cause: &str| Progress::Failed {
            cause: cause.into(),
            job_state: job.state.clone(),
        };
        if matches!(job.state.as_str(), "FINISHED" | "FAILED" | "CANCELED") {
            return ended("the job ended before it had the new parallelism");
        }
        // Someone may have changed other vertices since, which leaves this request in force.
        let still_asked = |now: &Requirements| {
            confirmed.wanted().iter().all(|wanted| {
                let now = now.get(&wanted.id);
                now.is_some_and(|now| now.parallelism.upper_bound == wanted.parallelism)
            })
        };
        match self.requirements(&target.jid) {
            Err(error) => return Progress::Unknown(error),
            Ok(now) if still_asked(&now) => {}
            Ok(_) if accepted => return ended("another parallelism was asked for since"),
            Ok(_) => return Progress::Unknown("Flink has not taken it so far".into()),
        }
        let why_not_yet = confirmed.wanted().iter().find_map(|wanted| {
            let at = job.vertices.iter().position(|v| v.id == wanted.id);
            let Some(at) = at else {
                return Some("Flink does not name the vertex any more".into());
            };
            let (vertex, number) = (&job.vertices[at], at + 1);
            if vertex.parallelism != wanted.parallelism {
                return Some(format!(
                    "#{number} is at {}, not {}. It may lack slots, or wait for the next \
                     checkpoint",
                    vertex.parallelism, wanted.parallelism
                ));
            }
            // A bounded source ends before its job does.
            let is_fine = matches!(vertex.status.as_str(), "RUNNING" | "FINISHED");
            (!is_fine).then(|| format!("#{number} is {}", vertex.status))
        });
        let why_not_yet = why_not_yet
            .or_else(|| (job.state != "RUNNING").then(|| format!("the job is {}", job.state)));
        match why_not_yet {
            None if confirmed.changes_nothing_now() => {
                Progress::Succeeded("nothing had to change for now".into())
            }
            None => Progress::Succeeded("the job runs with it".into()),
            Some(_) if is_recent => Progress::Running,
            Some(why) => Progress::Waiting(why),
        }
    }

    /// A cancel has no id to ask about, only the job. That it still runs is no news just
    /// after Flink took the request, but later, or without that, the cancel may be lost.
    fn canceled(&self, target: &Target, is_recent: bool) -> Progress {
        let job_state = self.job_state(target);
        match job_state.as_str() {
            "CANCELED" => Progress::Succeeded("the job is CANCELED".into()),
            "FINISHED" | "FAILED" => Progress::Failed {
                cause: "the job ended, but not by being canceled".into(),
                job_state,
            },
            "unknown" => Progress::Unknown(
                "the job, as it was, is no longer seen. A cluster in application mode shuts \
                 down with it"
                    .into(),
            ),
            "CANCELLING" => Progress::Running,
            _ if is_recent => Progress::Running,
            _ => Progress::Unknown(format!("the job is {job_state}")),
        }
    }

    /// What became of a job whose savepoint for stopping is there.
    fn stopped(&self, target: &Target, location: &str) -> Progress {
        let job_state = self.job_state(target);
        match job_state.as_str() {
            "FINISHED" => Progress::Succeeded(location.to_owned()),
            "FAILED" | "CANCELED" => Progress::Failed {
                cause: format!("the savepoint is at {location}, but the job did not finish"),
                job_state,
            },
            _ => Progress::Saved {
                location: location.to_owned(),
                job_state,
            },
        }
    }

    fn send(&self, confirmed: &Confirmed) -> Progress {
        let trigger_id = confirmed.trigger_id();
        let action = confirmed.action();
        let (path, body) = match action {
            Action::Rescale => (
                format!("/jobs/{}/resource-requirements", confirmed.target().jid),
                serde_json::json!(confirmed.requirements()),
            ),
            Action::Cancel => (
                format!("/jobs/{}?mode=cancel", confirmed.target().jid),
                serde_json::Value::Null,
            ),
            Action::Checkpoint => (
                format!("/jobs/{}/checkpoints", confirmed.target().jid),
                serde_json::json!({"checkpointType": "CONFIGURED", "triggerId": trigger_id}),
            ),
            // The directory goes along, so that it is the one the user saw.
            Action::Savepoint => (
                format!("/jobs/{}/savepoints", confirmed.target().jid),
                serde_json::json!({
                    "target-directory": confirmed.savepoint_dir(),
                    "cancel-job": false,
                    "formatType": "CANONICAL",
                    "triggerId": trigger_id,
                }),
            ),
            Action::Stop => (
                format!("/jobs/{}/stop", confirmed.target().jid),
                serde_json::json!({
                    "targetDirectory": confirmed.savepoint_dir(),
                    "drain": false,
                    "formatType": "CANONICAL",
                    "triggerId": trigger_id,
                }),
            ),
        };
        let url = format!("{}{path}", self.base_url);
        let sent = match action {
            Action::Cancel => self.agent.patch(url).send_empty(),
            Action::Rescale => self.agent.put(url).send_json(body),
            _ => self.agent.post(url).send_json(body),
        };
        let answer = sent.and_then(|mut response| {
            let status = response.status().as_u16();
            Ok((status, response.body_mut().read_to_string()?))
        });
        match answer {
            Ok((202, _)) if action == Action::Cancel => Progress::Running,
            Ok((200, _)) if action == Action::Rescale => Progress::Running,
            Ok((202, body)) => match serde_json::from_str::<Accepted>(&body) {
                Ok(accepted) if accepted.request_id == trigger_id => Progress::Running,
                _ => Progress::Unknown("the answer does not name this request".into()),
            },
            // A refusal of this request says nothing about the earlier one. 408 can come
            // from something between flinktop and Flink that had already passed it on.
            Ok((status @ 300..=499, body)) if !confirmed.is_resend() && status != 408 => {
                Progress::Rejected {
                    why: format!("{status} {}", first_error(&body)),
                    job_state: self.job_state(confirmed.target()),
                }
            }
            Ok((status, body)) => Progress::Unknown(format!("{status} {}", first_error(&body))),
            Err(error) => Progress::Unknown(error.to_string()),
        }
    }

    /// Flink says `COMPLETED` of a failed action too.
    fn outcome(&self, action: Action, target: &Target, body: &str) -> Progress {
        let answer: StatusAnswer = match serde_json::from_str(body) {
            Ok(answer) => answer,
            Err(error) => return Progress::Unknown(format!("unexpected answer: {error}")),
        };
        let no_result = || Progress::Unknown("Flink reports neither a result nor a failure".into());
        match (answer.status.id.as_str(), answer.operation) {
            ("IN_PROGRESS", _) => Progress::Running,
            (
                "COMPLETED",
                Some(Operation {
                    failure: Some(failure),
                    ..
                }),
            ) => {
                if action == Action::Stop {
                    // The job may have ended by it, and Flink's answer about the job was seen
                    // to be up to 3 s old.
                    thread::sleep(self.pause * 4);
                }
                Progress::Failed {
                    cause: failure
                        .stack_trace
                        .or(failure.class)
                        .unwrap_or_else(|| "Flink gave no reason".into()),
                    job_state: self.job_state(target),
                }
            }
            ("COMPLETED", Some(operation)) => {
                let result = match action {
                    Action::Checkpoint => {
                        operation.checkpoint_id.map(|id| format!("checkpoint {id}"))
                    }
                    Action::Cancel | Action::Rescale => None,
                    Action::Savepoint | Action::Stop => {
                        operation.location.filter(|location| !location.is_empty())
                    }
                };
                match result {
                    None => no_result(),
                    Some(location) if action == Action::Stop => self.stopped(target, &location),
                    Some(result) => Progress::Succeeded(result),
                }
            }
            _ => no_result(),
        }
    }

    /// `unknown` also when another job has taken the id, as after a new deployment in
    /// application mode, or when the job was started anew.
    fn job_state(&self, target: &Target) -> String {
        let job = self.read::<JobAnswer>(&format!("/jobs/{}", target.jid));
        job.ok()
            .filter(|job| job.name == target.name && job.start_time == target.start_time)
            .map_or_else(|| "unknown".into(), |job| job.state)
    }

    fn get(&self, path: &str) -> Result<(u16, String), String> {
        let url = format!("{}{path}", self.base_url);
        self.agent
            .get(&url)
            .call()
            .and_then(|mut response| {
                let status = response.status().as_u16();
                Ok((status, response.body_mut().read_to_string()?))
            })
            .map_err(|error| format!("GET {path}: {error}"))
    }

    fn read<T: DeserializeOwned>(&self, path: &str) -> Result<T, String> {
        parse(self.get(path)?).map_err(|error| format!("GET {path}: {error}"))
    }
}

/// 128 random bits as Flink writes them. While Flink remembers a request, another with the
/// same id does not start a second action.
pub fn new_trigger_id() -> Result<String, String> {
    let mut bytes = [0; 16];
    aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut bytes)
        .map_err(|_| "no random numbers available")?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn status_path(action: Action, jid: &str, trigger_id: &str) -> String {
    match action {
        Action::Checkpoint => format!("/jobs/{jid}/checkpoints/{trigger_id}"),
        Action::Savepoint | Action::Stop => format!("/jobs/{jid}/savepoints/{trigger_id}"),
        Action::Cancel | Action::Rescale => format!("/jobs/{jid}"),
    }
}

/// Flink 2.0 logs an error for each question about a request it does not know, so a long
/// wait asks less often.
fn pause_factor(attempt: u32) -> u32 {
    if attempt < 10 { 1 } else { 15 }
}

type Options = BTreeMap<String, Option<String>>;

fn cluster_id(options: &Options) -> Option<String> {
    first_set(
        options,
        &[
            "kubernetes.cluster-id",
            "yarn.application.id",
            "high-availability.cluster-id",
        ],
    )
}

/// Flink 2.0 and 2.3 prefer the newer key when both are set. On 2.3 the directory of the
/// cluster was also seen to win over another one set for the job.
fn savepoint_dir(options: &Options) -> Option<String> {
    first_set(
        options,
        &[
            "execution.checkpointing.savepoint-dir",
            "state.savepoints.dir",
        ],
    )
}

fn first_set(options: &Options, keys: &[&str]) -> Option<String> {
    let mut values = keys.iter().filter_map(|key| options.get(*key)?.as_ref());
    values.find(|value| !value.trim().is_empty()).cloned()
}

fn parse<T: DeserializeOwned>((status, body): (u16, String)) -> Result<T, String> {
    if status != 200 {
        return Err(format!("{status} {}", first_error(&body)));
    }
    serde_json::from_str(&body).map_err(|error| error.to_string())
}

/// Flink puts a stack trace into the message; its first line says what is wrong.
fn first_error(body: &str) -> String {
    #[derive(Deserialize)]
    struct Errors {
        errors: Vec<String>,
    }
    let errors = serde_json::from_str::<Errors>(body).map(|e| e.errors);
    let message = errors.ok().and_then(|errors| errors.into_iter().next());
    let line = message.as_deref().and_then(|m| m.lines().next());
    line.unwrap_or_default().to_owned()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::sync::{Arc, Mutex};

    use super::*;

    pub const JID: &str = "3f9a1c00000000000000000000000000";
    pub const TRIGGER: &str = "11111111111111111111111111111111";

    pub type Requests = Arc<Mutex<Vec<String>>>;

    /// Answers with what `reply` makes of "METHOD path", or hangs up for `None`.
    pub fn serve(
        reply: impl Fn(&str) -> Option<(u16, String)> + Send + 'static,
    ) -> (Actions, Requests) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Requests::default();
        let log = requests.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let request = line.rsplit_once(' ').unwrap().0.to_owned();
                let mut length = 0;
                loop {
                    line.clear();
                    reader.read_line(&mut line).unwrap();
                    if line.trim().is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body = String::from_utf8(body).unwrap();
                log.lock().unwrap().push(format!("{request} {body}"));
                if let Some((status, body)) = reply(&request) {
                    let length = body.len();
                    write!(
                        stream,
                        "HTTP/1.1 {status} X\r\nLocation: /elsewhere\r\n\
                         Content-Length: {length}\r\nConnection: close\r\n\r\n{body}"
                    )
                    .unwrap();
                }
            }
        });
        let mut actions = Actions::new(&url, Duration::from_secs(5), TlsConfig::default());
        actions.pause = Duration::from_millis(1);
        (actions, requests)
    }

    pub fn posts(requests: &Requests) -> usize {
        let requests = requests.lock().unwrap();
        requests.iter().filter(|r| !r.starts_with("GET ")).count()
    }

    pub fn facts() -> Facts {
        Facts {
            target: Target {
                jid: JID.into(),
                name: "orders".into(),
                start_time: 7,
            },
            state: "RUNNING".into(),
            job_type: "STREAMING".into(),
            cluster_id: Ok(None),
            tolerable_failures: Some(0),
            savepoint_dir: Ok(Some("s3://sp".into())),
            snapshots: Ok(Snapshots {
                running_savepoints: 0,
                has_unlisted: false,
                restored_from: None,
                latest_checkpoint: None,
            }),
            allows_stop: Ok(true),
            keeps_checkpoints: Some(false),
            vertices: Ok(None),
        }
    }

    pub fn accepted() -> Option<(u16, String)> {
        Some((202, format!(r#"{{"request-id":"{TRIGGER}"}}"#)))
    }

    /// Runs a checkpoint until it is certain or three states were reported.
    fn run(
        is_resend: bool,
        reply: impl Fn(&str) -> Option<(u16, String)> + Send + 'static,
    ) -> (Vec<Progress>, usize) {
        let (seen, requests) = run_logged(Action::Checkpoint, is_resend, reply);
        (seen, posts(&requests))
    }

    fn run_logged(
        action: Action,
        is_resend: bool,
        reply: impl Fn(&str) -> Option<(u16, String)> + Send + 'static,
    ) -> (Vec<Progress>, Requests) {
        let (actions, requests) = serve(reply);
        let seen = Mutex::new(Vec::new());
        actions.run(
            &Confirmed::for_test(action, TRIGGER, is_resend),
            |progress| {
                let mut seen = seen.lock().unwrap();
                seen.push(progress);
                seen.len() < 3
            },
        );
        (seen.into_inner().unwrap(), requests)
    }

    #[test]
    fn asks_about_the_very_id_it_sent_until_the_end_is_known() {
        let asked = Mutex::new(0);
        let (seen, requests) = run_logged(Action::Checkpoint, false, move |request| {
            if request.starts_with("POST") {
                return None;
            }
            let mut asked = asked.lock().unwrap();
            *asked += 1;
            let body = match *asked {
                1 => r#"{"status":{"id":"IN_PROGRESS"},"operation":null}"#,
                _ => r#"{"status":{"id":"COMPLETED"},"operation":{"checkpointId":9}}"#,
            };
            Some((200, body.into()))
        });

        assert!(matches!(seen[0], Progress::Unknown(_)));
        assert_eq!(seen[1], Progress::Running);
        assert_eq!(seen[2], Progress::Succeeded("checkpoint 9".into()));
        let requests = requests.lock().unwrap();
        let body = requests[0]
            .strip_prefix(&format!("POST /jobs/{JID}/checkpoints "))
            .unwrap();
        let expected = serde_json::json!({"checkpointType": "CONFIGURED", "triggerId": TRIGGER});
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            expected
        );
        let status = format!("GET /jobs/{JID}/checkpoints/{TRIGGER} ");
        assert_eq!(requests[1..], [status.clone(), status]);
    }

    #[test]
    fn keeps_asking_after_answers_that_say_nothing() {
        for (status, body) in [(404, "{}"), (503, ""), (200, "<html>")] {
            let (seen, _) = run(false, move |request| {
                if request.starts_with("POST") {
                    return accepted();
                }
                Some((status, body.into()))
            });
            assert_eq!(seen.len(), 3, "{status}");
            assert!(matches!(seen[2], Progress::Unknown(_)), "{status}");
        }
    }

    #[test]
    fn goes_straight_to_the_confirmed_address_on_a_new_connection() {
        let (actions, _) = serve(|_| None);
        let config = actions.agent.config();
        assert!(config.proxy().is_none());
        assert_eq!(config.max_redirects(), 0);
        assert_eq!(config.max_idle_connections(), 0);
    }

    #[test]
    fn a_lost_answer_is_unknown_and_the_request_is_not_repeated() {
        let (seen, posts) = run(false, |request| {
            (!request.starts_with("POST")).then(|| (404, "{}".into()))
        });

        assert!(seen.iter().all(|p| matches!(p, Progress::Unknown(_))));
        assert_eq!(posts, 1);
    }

    #[test]
    fn a_failure_that_flink_calls_completed_is_a_failure() {
        let (seen, _) = run(false, |request| {
            if request.starts_with("POST") {
                return accepted();
            }
            let body = if request.contains("/checkpoints/") {
                r#"{"status":{"id":"COMPLETED"},
                    "operation":{"checkpointId":4,"failureCause":{"class":"X","stack-trace":"boom"}}}"#
            } else {
                r#"{"name":"orders","state":"RESTARTING","start-time":7,"job-type":"STREAMING"}"#
            };
            Some((200, body.into()))
        });

        let failed = Progress::Failed {
            cause: "boom".into(),
            job_state: "RESTARTING".into(),
        };
        assert_eq!(seen, [Progress::Running, failed]);
    }

    #[test]
    fn success_needs_a_checkpoint_id() {
        let ended = |operation: &'static str| {
            let (seen, _) = run(false, move |request| {
                if request.starts_with("POST") {
                    return accepted();
                }
                let body = format!(r#"{{"status":{{"id":"COMPLETED"}},"operation":{operation}}}"#);
                Some((200, body))
            });
            seen.last().unwrap().clone()
        };

        let succeeded = Progress::Succeeded("checkpoint 9".into());
        assert_eq!(ended(r#"{"checkpointId":9}"#), succeeded);
        assert!(matches!(ended("{}"), Progress::Unknown(_)));
        assert!(matches!(ended("null"), Progress::Unknown(_)));
        let (seen, _) = run(false, |request| {
            if request.starts_with("POST") {
                return accepted();
            }
            let body = r#"{"status":{"id":"NEW"},"operation":{"checkpointId":9}}"#;
            Some((200, body.into()))
        });
        assert!(matches!(seen[1], Progress::Unknown(_)));
    }

    fn set(options: &[(&str, &str)]) -> Options {
        let option = |(key, value): &(&str, &str)| ((*key).into(), Some((*value).into()));
        options.iter().map(option).collect()
    }

    #[test]
    fn finds_the_savepoint_directory_as_flink_does() {
        let old = ("state.savepoints.dir", "s3://old");
        let new = ("execution.checkpointing.savepoint-dir", "s3://new");
        let dir = |options: &[(&str, &str)]| savepoint_dir(&set(options));
        assert_eq!(dir(&[old, new]).as_deref(), Some("s3://new"));
        assert_eq!(dir(&[old]).as_deref(), Some("s3://old"));
        assert_eq!(dir(&[(new.0, " ")]), None);
        assert_eq!(dir(&[("rest.port", "1")]), None);
    }

    #[test]
    fn names_the_cluster_by_what_runs_it() {
        let id = |options: &[(&str, &str)]| cluster_id(&set(options));
        let ha = ("high-availability.cluster-id", "/ha");
        assert_eq!(id(&[ha]).as_deref(), Some("/ha"));
        assert_eq!(
            id(&[ha, ("yarn.application.id", "app_1")]).as_deref(),
            Some("app_1")
        );
        assert_eq!(
            id(&[ha, ("kubernetes.cluster-id", "k")]).as_deref(),
            Some("k")
        );
        assert_eq!(id(&[("rest.port", "1")]), None);
    }

    #[test]
    fn tells_a_refusal_from_an_answer_that_proves_nothing() {
        let first = |status: u16, is_resend: bool| {
            let (seen, posts) = run(is_resend, move |request| {
                let error = r#"{"errors":["no\n\tat org.apache"]}"#;
                let status = if request.starts_with("POST") {
                    status
                } else {
                    404
                };
                Some((status, error.into()))
            });
            assert_eq!(posts, 1);
            seen[0].clone()
        };

        let rejected = |why: &str| Progress::Rejected {
            why: why.into(),
            job_state: "unknown".into(),
        };
        assert_eq!(first(400, false), rejected("400 no"));
        // Not followed either: the only request is the one to the confirmed address.
        assert_eq!(first(307, false), rejected("307 no"));
        for status in [200, 202, 408, 500, 502, 504] {
            assert!(
                matches!(first(status, false), Progress::Unknown(_)),
                "{status}"
            );
        }
        assert!(matches!(first(400, true), Progress::Unknown(_)));
        let (seen, _) = run(false, |_| Some((202, r#"{"request-id":"other"}"#.into())));
        assert!(matches!(seen[0], Progress::Unknown(_)));
    }

    #[test]
    fn facts_are_never_guessed() {
        let read = |job: &'static str| {
            let (actions, _) = serve(move |request| {
                match request {
                r if r.ends_with(JID) => Some((200, job.into())),
                r if r.ends_with("/checkpoints/config") => Some((
                    200,
                    r#"{"interval":2000,"tolerable_failed_checkpoints":0,
                        "externalization":{"enabled":false,"delete_on_cancellation":true}}"#
                        .into(),
                )),
                r if r.ends_with("/checkpoints") => Some((
                    200,
                    r#"{"counts":{"in_progress":3},"history":[{"is_savepoint":true,"status":"IN_PROGRESS"},
                        {"is_savepoint":false,"status":"IN_PROGRESS"},
                        {"is_savepoint":true,"status":"COMPLETED"}],
                        "latest":{"restored":{"external_path":"s3://sp/0"},"completed":{"id":41,
                            "latest_ack_timestamp":100,"external_path":"s3://cp/chk-41"}}}"#
                        .into(),
                )),
                "GET /config" => Some((200, r#"{"features":{"web-cancel":false,"web-rescale":false}}"#.into())),
                r if r.ends_with("/jobmanager/config") => Some((
                    200,
                    r#"[{"key":"kubernetes.cluster-id","value":"prod"},
                        {"key":"state.savepoints.dir","value":"s3://sp"}]"#
                        .into(),
                )),
                _ => None,
            }
            });
            actions.facts(JID, Action::Stop)
        };

        let known = read(
            r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"STREAMING","now":32100}"#,
        );
        let expected = Facts {
            cluster_id: Ok(Some("prod".into())),
            snapshots: Ok(Snapshots {
                running_savepoints: 1,
                has_unlisted: true,
                restored_from: Some("s3://sp/0".into()),
                latest_checkpoint: Some(Checkpoint {
                    id: 41,
                    age_ms: Some(32_000),
                    path: Some("s3://cp/chk-41".into()),
                }),
            }),
            allows_stop: Ok(false),
            ..facts()
        };
        assert_eq!(known, Ok(expected));
        assert!(read(r#"{"name":"orders","state":"RUNNING","job-type":"STREAMING"}"#).is_err());
    }

    #[test]
    fn unreadable_checkpoint_settings_are_not_taken_for_a_value() {
        let read = |status: u16, config: &'static str| {
            let (actions, _) = serve(move |request| {
                if request.contains("/jobmanager/") || request.ends_with("/checkpoints") {
                    return Some((503, String::new()));
                }
                if request.contains("/checkpoints/config") {
                    return Some((status, config.into()));
                }
                let job =
                    r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"STREAMING"}"#;
                Some((200, job.into()))
            });
            actions.facts(JID, Action::Stop)
        };
        let off = |facts: Result<Facts, String>| facts.unwrap().tolerable_failures.is_none();

        let on = read(200, r#"{"interval":2000,"tolerable_failed_checkpoints":2}"#).unwrap();
        assert_eq!(on.tolerable_failures, Some(2));
        assert!(on.cluster_id.is_err(), "unread is not unset");
        assert!(on.savepoint_dir.is_err(), "unread is not unset");
        assert!(on.snapshots.is_err(), "unread is not none");
        assert!(on.allows_stop.is_err(), "unread is not allowed");
        assert_eq!(on.keeps_checkpoints, None, "unread is not kept");
        for (enabled, delete, keeps) in [
            (true, false, true),
            (true, true, false),
            (false, false, false),
        ] {
            let config = format!(
                r#"{{"interval":1,"tolerable_failed_checkpoints":0,"externalization":
                    {{"enabled":{enabled},"delete_on_cancellation":{delete}}}}}"#
            );
            let facts = read(200, config.leak()).unwrap();
            assert_eq!(facts.keeps_checkpoints, Some(keeps));
        }
        assert!(off(read(404, "{}")));
        assert!(off(read(
            200,
            r#"{"interval":9223372036854775807,"tolerable_failed_checkpoints":0}"#
        )));
        assert!(off(read(
            200,
            r#"{"interval":0,"tolerable_failed_checkpoints":0}"#
        )));
        let (actions, _) = serve(|request| {
            let job = r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"BATCH"}"#;
            Some(if request.ends_with(JID) {
                (200, job.into())
            } else {
                (404, "{}".into())
            })
        });
        let none = actions.facts(JID, Action::Stop).unwrap().snapshots;
        assert_eq!(none, Ok(Snapshots::default()), "a job without checkpoints");
        assert!(read(500, "{}").is_err());
        assert!(read(200, r#"{"interval":2000}"#).is_err());
    }

    /// ureq reads the variables when the agent is made, so this runs itself again with them.
    #[test]
    fn takes_no_proxy_from_the_environment() {
        const IS_CHILD: &str = "FLINKTOP_TEST_PROXY_CHILD";
        if std::env::var_os(IS_CHILD).is_some() {
            let by_default = ureq::Agent::new_with_defaults();
            assert!(by_default.config().proxy().is_some(), "proves nothing");
            let actions = Actions::new("http://a", Duration::from_secs(1), TlsConfig::default());
            assert!(actions.agent.config().proxy().is_none());
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "actions::tests::takes_no_proxy_from_the_environment",
            ])
            .env(IS_CHILD, "1")
            .env("ALL_PROXY", "http://127.0.0.1:9")
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{text}");
        assert!(text.contains("1 passed"), "{text}");
    }

    #[test]
    fn asks_nothing_for_an_id_that_would_change_the_path() {
        let (actions, requests) = serve(|_| None);
        assert!(actions.facts("../jobs/x", Action::Stop).is_err());
        assert!(actions.facts("", Action::Stop).is_err());
        assert!(requests.lock().unwrap().is_empty());
    }

    #[test]
    fn offers_a_checkpoint_only_where_one_can_be_taken() {
        let refused = |change: fn(&mut Facts)| {
            let mut facts = facts();
            change(&mut facts);
            facts.refusal(Action::Checkpoint).is_some()
        };
        assert!(!refused(|_| {}));
        assert!(refused(|f| f.state = "RESTARTING".into()));
        assert!(refused(|f| f.job_type = "BATCH".into()));
        assert!(refused(|f| f.tolerable_failures = None));
    }

    #[test]
    fn offers_a_savepoint_only_where_it_can_be_put() {
        let refusal = |change: fn(&mut Facts)| {
            let mut facts = facts();
            change(&mut facts);
            facts.refusal(Action::Savepoint)
        };
        assert_eq!(refusal(|_| {}), None);
        assert_eq!(refusal(|f| f.tolerable_failures = None), None);
        assert!(refusal(|f| f.state = "RESTARTING".into()).is_some());
        assert!(refusal(|f| f.job_type = "BATCH".into()).is_some());
        let unset = refusal(|f| f.savepoint_dir = Ok(None)).unwrap();
        assert!(unset.contains("execution.checkpointing.savepoint-dir"));
        let unread = refusal(|f| f.savepoint_dir = Err("503".into())).unwrap();
        assert!(unread.contains("Could not read"));
    }

    #[test]
    fn a_savepoint_goes_where_the_user_was_told_and_leaves_the_job_running() {
        let (seen, requests) = run_logged(Action::Savepoint, false, |request| {
            if request.starts_with("POST") {
                return accepted();
            }
            let body = r#"{"status":{"id":"COMPLETED"},"operation":{"location":"s3://sp/1"}}"#;
            Some((200, body.into()))
        });

        assert_eq!(
            seen,
            [Progress::Running, Progress::Succeeded("s3://sp/1".into())]
        );
        let requests = requests.lock().unwrap();
        let body = requests[0]
            .strip_prefix(&format!("POST /jobs/{JID}/savepoints "))
            .unwrap();
        let expected = serde_json::json!({
            "target-directory": "s3://sp",
            "cancel-job": false,
            "formatType": "CANONICAL",
            "triggerId": TRIGGER,
        });
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            expected
        );
        assert_eq!(
            requests[1],
            format!("GET /jobs/{JID}/savepoints/{TRIGGER} ")
        );
    }

    #[test]
    fn a_savepoint_succeeds_only_with_a_location_and_no_failure() {
        let ended = |operation: &'static str| {
            let (seen, _) = run_logged(Action::Savepoint, false, move |request| {
                if request.starts_with("POST") {
                    return accepted();
                }
                if !request.contains("/savepoints/") {
                    return None;
                }
                let body = format!(r#"{{"status":{{"id":"COMPLETED"}},"operation":{operation}}}"#);
                Some((200, body))
            });
            seen.last().unwrap().clone()
        };
        for nothing in ["{}", "null", r#"{"location":""}"#, r#"{"checkpointId":9}"#] {
            assert!(matches!(ended(nothing), Progress::Unknown(_)), "{nothing}");
        }
        let failed =
            r#"{"location":"s3://sp/1","failure-cause":{"class":"X","stack-trace":"boom"}}"#;
        assert_eq!(
            ended(failed),
            Progress::Failed {
                cause: "boom".into(),
                job_state: "unknown".into(),
            }
        );
    }

    #[test]
    fn offers_a_stop_only_where_the_cluster_allows_it_and_a_savepoint_can_be_put() {
        let refusal = |change: fn(&mut Facts)| {
            let mut facts = facts();
            change(&mut facts);
            facts.refusal(Action::Stop)
        };
        assert_eq!(refusal(|_| {}), None);
        for change in [
            (|f| f.state = "RESTARTING".into()) as fn(&mut Facts),
            |f| f.job_type = "BATCH".into(),
            |f| f.savepoint_dir = Ok(None),
            |f| f.savepoint_dir = Err("503".into()),
            |f| f.allows_stop = Err("503".into()),
        ] {
            assert!(refusal(change).is_some());
        }
        let forbidden = refusal(|f| f.allows_stop = Ok(false)).unwrap();
        assert!(forbidden.contains("web.cancel.enable"));
    }

    #[test]
    fn offers_a_cancel_for_any_job_that_is_not_over_where_the_cluster_allows_it() {
        let refusal = |change: fn(&mut Facts)| {
            let mut facts = facts();
            change(&mut facts);
            facts.refusal(Action::Cancel)
        };
        for change in [
            (|_| {}) as fn(&mut Facts),
            |f| f.state = "RESTARTING".into(),
            |f| f.state = "CREATED".into(),
            |f| f.job_type = "BATCH".into(),
            |f| f.savepoint_dir = Ok(None),
            |f| f.tolerable_failures = None,
        ] {
            assert_eq!(refusal(change), None);
        }
        for change in [
            (|f| f.state = "CANCELED".into()) as fn(&mut Facts),
            |f| f.state = "CANCELLING".into(),
            |f| f.state = "FINISHED".into(),
            |f| f.state = "FAILED".into(),
            |f| f.state = "SUSPENDED".into(),
            |f| f.allows_stop = Ok(false),
            |f| f.allows_stop = Err("503".into()),
        ] {
            assert!(refusal(change).is_some());
        }
    }

    #[test]
    fn a_newer_checkpoint_does_not_ask_again_but_its_loss_does() {
        let checkpoint = |id, path: Option<&str>| {
            Some(Checkpoint {
                id,
                age_ms: Some(0),
                path: path.map(Into::into),
            })
        };
        let with = |latest_checkpoint| Facts {
            snapshots: Ok(Snapshots {
                latest_checkpoint,
                ..facts().snapshots.unwrap()
            }),
            ..facts()
        };
        let shown = with(checkpoint(1, Some("/1")));
        let next = with(checkpoint(2, Some("/2")));
        for action in Action::ALL {
            assert!(next.is_as_shown(&shown, action));
        }
        for changed in [
            with(None),
            with(checkpoint(1, None)),
            Facts {
                keeps_checkpoints: None,
                ..shown.clone()
            },
        ] {
            assert!(!changed.is_as_shown(&shown, Action::Cancel));
            assert!(changed.is_as_shown(&shown, Action::Savepoint));
        }
        let restored = |path: Option<&str>| Facts {
            snapshots: Ok(Snapshots {
                restored_from: path.map(Into::into),
                ..Snapshots::default()
            }),
            ..facts()
        };
        assert!(restored(Some("/9")).is_as_shown(&restored(Some("/5")), Action::Cancel));
        assert!(!restored(Some("/9")).is_as_shown(&restored(None), Action::Cancel));
        assert!(!restored(Some("/9")).is_as_shown(&restored(Some("/5")), Action::Stop));
        let restarting = Facts {
            state: "RESTARTING".into(),
            ..shown.clone()
        };
        assert!(restarting.is_as_shown(&shown, Action::Cancel));
        assert!(!restarting.is_as_shown(&shown, Action::Stop));
    }

    /// Cancels a job. The states of the job come from `jobs`, whose last one stays.
    fn cancel(status: Option<u16>, jobs: &'static [&'static str]) -> (Vec<Progress>, Requests) {
        let count = Mutex::new(0);
        run_logged(Action::Cancel, false, move |request| {
            if !request.starts_with("GET") {
                return status.map(|status| (status, "{}".into()));
            }
            let mut count = count.lock().unwrap();
            let state = jobs[(*count).min(jobs.len() - 1)];
            *count += 1;
            let body = format!(
                r#"{{"name":"orders","state":"{state}","start-time":7,"job-type":"STREAMING"}}"#
            );
            Some((200, body))
        })
    }

    #[test]
    fn a_cancel_has_succeeded_only_once_the_job_is_canceled() {
        // Flink still calls it RUNNING for up to 3 s.
        let (seen, _) = cancel(Some(202), &["RUNNING", "CANCELED"]);
        assert_eq!(seen[1], Progress::Running);
        let (seen, requests) = cancel(Some(202), &["CANCELLING", "CANCELED"]);
        assert_eq!(seen[..2], [Progress::Running, Progress::Running]);
        assert!(matches!(seen[2], Progress::Succeeded(_)) && seen.len() == 3);
        let requests = requests.lock().unwrap();
        let changes: Vec<_> = requests.iter().filter(|r| !r.starts_with("GET")).collect();
        assert_eq!(changes, [&format!("PATCH /jobs/{JID}?mode=cancel ")]);

        for state in [&["FINISHED"], &["FAILED"]] {
            let (seen, _) = cancel(Some(202), state);
            assert!(matches!(&seen[1], Progress::Failed { .. }));
        }
        let (seen, _) = cancel(Some(404), &["RUNNING"]);
        assert!(matches!(&seen[..], [Progress::Rejected { .. }]));
    }

    #[test]
    fn a_job_that_still_runs_after_a_lost_cancel_is_no_sign_of_it() {
        let (seen, requests) = cancel(None, &["RUNNING"]);
        assert!(seen.len() > 1);
        assert!(seen.iter().all(|p| matches!(p, Progress::Unknown(_))));
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests.iter().filter(|r| r.starts_with("PATCH")).count(),
            1
        );

        // Flink took it, but the job runs on.
        let (actions, _) = serve(|request| {
            let body =
                r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"STREAMING"}"#;
            let status = if request.starts_with("GET") { 200 } else { 202 };
            Some((status, body.into()))
        });
        let seen = Mutex::new(Vec::new());
        actions.run(
            &Confirmed::for_test(Action::Cancel, TRIGGER, false),
            |progress| {
                let mut seen = seen.lock().unwrap();
                seen.push(progress);
                seen.len() < 12
            },
        );
        let seen = seen.into_inner().unwrap();
        assert!(seen[..11].iter().all(|p| *p == Progress::Running));
        assert!(matches!(seen[11], Progress::Unknown(_)));

        let (actions, _) = serve(|_| None);
        let gone = actions.canceled(&facts().target, true);
        assert!(matches!(gone, Progress::Unknown(_)));
    }

    /// A source at 2 of up to 2, and a sink that shall stay at 1.
    pub fn rescalable() -> Facts {
        let vertex = |id: &str, name: &str, parallelism, lower_bound, max_parallelism| Vertex {
            id: id.into(),
            name: name.into(),
            parallelism,
            max_parallelism,
            bounds: Bounds {
                lower_bound,
                upper_bound: parallelism,
            },
        };
        Facts {
            vertices: Ok(Some(vec![
                vertex("a1", "Source", 2, 2, 128),
                vertex("b2", "Sink", 1, 1, 1),
            ])),
            ..facts()
        }
    }

    #[test]
    fn offers_a_rescale_only_where_it_keeps_the_state() {
        let refusal = |change: fn(&mut Facts)| {
            let mut facts = rescalable();
            change(&mut facts);
            facts.refusal(Action::Rescale)
        };
        assert_eq!(refusal(|_| {}), None);
        assert_eq!(refusal(|f| f.savepoint_dir = Ok(None)), None);
        for change in [
            (|f| f.state = "RESTARTING".into()) as fn(&mut Facts),
            |f| f.job_type = "BATCH".into(),
            |f| f.tolerable_failures = None,
            |f| f.vertices = Ok(None),
            |f| f.vertices = Err("503".into()),
        ] {
            assert!(refusal(change).is_some());
        }
    }

    #[test]
    fn reads_what_each_vertex_may_use() {
        let read_for = |action, features: &'static str, requirements: Option<&'static str>| {
            let (actions, _) = serve(move |request| {
                let body = match request {
                    r if r.ends_with(JID) => {
                        r#"{"name":"orders","state":"RUNNING","start-time":7,
                            "job-type":"STREAMING","vertices":[
                            {"id":"a1","name":"Source","parallelism":2,"maxParallelism":128,
                             "status":"RUNNING"},
                            {"id":"b2","name":"Sink","parallelism":1,"maxParallelism":1,
                             "status":"RUNNING"}]}"#
                    }
                    "GET /config" => features,
                    r if r.ends_with("/resource-requirements") => requirements?,
                    r if r.ends_with("/checkpoints/config") => {
                        r#"{"interval":2000,"tolerable_failed_checkpoints":0}"#
                    }
                    _ => return Some((503, "{}".into())),
                };
                Some((200, body.into()))
            });
            actions.facts(JID, action).unwrap().vertices
        };
        let read = |features, requirements| read_for(Action::Rescale, features, requirements);
        const ON: &str = r#"{"features":{"web-cancel":true,"web-rescale":true}}"#;
        const OFF: &str = r#"{"features":{"web-cancel":true,"web-rescale":false}}"#;
        const BOTH: &str = r#"{"a1":{"parallelism":{"lowerBound":2,"upperBound":2}},
            "b2":{"parallelism":{"lowerBound":1,"upperBound":1}}}"#;
        assert_eq!(read(ON, Some(BOTH)), rescalable().vertices);
        assert_eq!(read(OFF, None), Ok(None), "it is not even asked for");
        let for_cancel = read_for(Action::Cancel, ON, None);
        assert_eq!(for_cancel, Ok(None), "a cancel does not wait for it");
        assert!(read("{}", Some(BOTH)).is_err());
        for other in [
            None,
            Some("{}"),
            Some(r#"{"a1":{"parallelism":{"lowerBound":2,"upperBound":2}}}"#),
            Some(
                r#"{"a1":{"parallelism":{"lowerBound":2,"upperBound":2}},
                "b2":{"parallelism":{"lowerBound":1,"upperBound":1}},
                "c3":{"parallelism":{"lowerBound":1,"upperBound":1}}}"#,
            ),
        ] {
            assert!(read(ON, other).is_err(), "{other:?}");
        }
        let (actions, _) = serve(|request| {
            let body = match request.ends_with("/resource-requirements") {
                true => "{}",
                false => r#"{"name":"orders","state":"RUNNING","start-time":7,"vertices":[]}"#,
            };
            Some((200, body.into()))
        });
        assert!(actions.vertices(JID).is_err(), "nothing to choose from");
    }

    #[test]
    fn a_changed_parallelism_asks_again() {
        let shown = rescalable();
        let mut changed = shown.clone();
        changed.vertices.as_mut().unwrap().as_mut().unwrap()[0].parallelism = 1;
        assert!(!changed.is_as_shown(&shown, Action::Rescale));
        let mut newer = shown.clone();
        let latest = |id| {
            Some(Checkpoint {
                id,
                ..Checkpoint::default()
            })
        };
        newer.snapshots.as_mut().unwrap().latest_checkpoint = latest(2);
        assert!(
            !newer.is_as_shown(&shown, Action::Rescale),
            "there was none"
        );
        let mut older = newer.clone();
        older.snapshots.as_mut().unwrap().latest_checkpoint = latest(1);
        assert!(newer.is_as_shown(&older, Action::Rescale));
    }

    /// Asks for 3 sources. Each time it is asked about, the job has the next of `jobs`:
    /// its state, the parallelism of the source, and the state of that.
    fn rescale(
        status: Option<u16>,
        bounds: &'static str,
        jobs: impl Into<Vec<(&'static str, i64, &'static str)>>,
        most: usize,
    ) -> (Vec<Progress>, Requests) {
        let (count, jobs) = (Mutex::new(0), jobs.into());
        let (actions, requests) = serve(move |request| {
            if !request.starts_with("GET") {
                return status.map(|status| (status, "{}".into()));
            }
            if request.ends_with("/resource-requirements") {
                if bounds.is_empty() {
                    return None;
                }
                let source = format!(r#"{{"a1":{{"parallelism":{bounds}}},"#);
                let sink = r#""b2":{"parallelism":{"lowerBound":1,"upperBound":1}}}"#;
                return Some((200, source + sink));
            }
            let mut count = count.lock().unwrap();
            let (state, parallelism, status) = jobs[(*count).min(jobs.len() - 1)];
            *count += 1;
            let body = format!(
                r#"{{"name":"orders","state":"{state}","start-time":7,"job-type":"STREAMING",
                    "vertices":[{{"id":"a1","name":"Source","parallelism":{parallelism},
                    "maxParallelism":128,"status":"{status}"}}]}}"#
            );
            Some((200, body))
        });
        let wanted = vec![Wanted {
            id: "a1".into(),
            parallelism: 3,
        }];
        let seen = Mutex::new(Vec::new());
        actions.run(
            &Confirmed::rescale_for_test(rescalable(), wanted),
            |progress| {
                let mut seen = seen.lock().unwrap();
                seen.push(progress);
                seen.len() < most
            },
        );
        (seen.into_inner().unwrap(), requests)
    }

    const TAKEN: &str = r#"{"lowerBound":2,"upperBound":3}"#;
    const OLD: &str = r#"{"lowerBound":2,"upperBound":2}"#;

    #[test]
    fn a_rescale_has_succeeded_only_once_the_job_runs_with_the_new_parallelism() {
        let jobs = &[
            ("RUNNING", 2, "RUNNING"),
            ("RESTARTING", 3, "RUNNING"),
            ("RUNNING", 3, "DEPLOYING"),
            ("RUNNING", 3, "RUNNING"),
        ];
        let (seen, requests) = rescale(Some(200), TAKEN, jobs, 9);
        assert_eq!(seen.len(), 5);
        assert!(seen[..4].iter().all(|p| *p == Progress::Running));
        assert_eq!(seen[4], Progress::Succeeded("the job runs with it".into()));

        let requests = requests.lock().unwrap();
        let changes: Vec<_> = requests.iter().filter(|r| !r.starts_with("GET")).collect();
        assert_eq!(changes.len(), 1);
        let body = changes[0]
            .strip_prefix(&format!("PUT /jobs/{JID}/resource-requirements "))
            .unwrap();
        let expected = serde_json::json!({
            "a1": {"parallelism": {"lowerBound": 2, "upperBound": 3}},
            "b2": {"parallelism": {"lowerBound": 1, "upperBound": 1}},
        });
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            expected
        );
    }

    #[test]
    fn a_rescale_that_lacks_slots_waits_and_does_not_succeed() {
        let (seen, _) = rescale(Some(200), TAKEN, [("RUNNING", 2, "RUNNING")], 18);
        assert!(seen[..17].iter().all(|p| *p == Progress::Running));
        let Progress::Waiting(why) = &seen[17] else {
            panic!("{:?}", seen[17]);
        };
        assert!(why.contains("#1 is at 2, not 3"), "{why}");
        assert!(!seen[17].is_final());
        for (job, expected) in [
            (("RUNNING", 3, "INITIALIZING"), "#1 is INITIALIZING"),
            (("RESTARTING", 3, "RUNNING"), "the job is RESTARTING"),
        ] {
            let (seen, _) = rescale(Some(200), TAKEN, vec![job], 18);
            assert_eq!(seen[17], Progress::Waiting(expected.into()));
        }
    }

    #[test]
    fn says_what_else_became_of_a_rescale() {
        let runs: &[_] = &[("RUNNING", 2, "RUNNING")];
        // Someone else asked for another one after it.
        let (seen, _) = rescale(Some(200), OLD, runs, 9);
        assert!(matches!(&seen[1], Progress::Failed { .. }));
        for state in ["FAILED", "FINISHED", "CANCELED"] {
            let (seen, _) = rescale(Some(200), TAKEN, vec![(state, 3, state)], 9);
            assert!(matches!(&seen[1], Progress::Failed { .. }), "{state}");
        }
        // Someone else changed only the sink, or the least of the source.
        const STILL_ASKED: &str = r#"{"lowerBound":1,"upperBound":3}"#;
        let (seen, _) = rescale(Some(200), STILL_ASKED, runs, 3);
        assert_eq!(seen[2], Progress::Running);
        // A bounded source is done, and the job goes on.
        let (seen, _) = rescale(Some(200), TAKEN, [("RUNNING", 3, "FINISHED")], 9);
        assert!(matches!(seen[1], Progress::Succeeded(_)));
        // Flink holds back what the job may use.
        let (seen, _) = rescale(Some(200), "", [("RUNNING", 3, "RUNNING")], 3);
        assert!(matches!(seen[1], Progress::Unknown(_)));
        let (seen, _) = rescale(Some(409), OLD, runs, 9);
        assert!(matches!(&seen[..], [Progress::Rejected { .. }]));

        // Without an answer, what Flink holds tells whether it came through.
        let (seen, requests) = rescale(None, OLD, runs, 4);
        assert!(seen.iter().all(|p| matches!(p, Progress::Unknown(_))));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.iter().filter(|r| r.starts_with("PUT")).count(), 1);
        let (seen, _) = rescale(None, TAKEN, [("RUNNING", 3, "RUNNING")], 9);
        assert!(matches!(seen[0], Progress::Unknown(_)));
        assert!(matches!(seen[1], Progress::Succeeded(_)));
    }

    #[test]
    fn the_body_of_a_rescale_lowers_the_least_with_the_most_and_leaves_the_rest() {
        let wanted = [Wanted {
            id: "a1".into(),
            parallelism: 1,
        }];
        let body = serde_json::json!(requirements(&rescalable(), &wanted));
        let expected = serde_json::json!({
            "a1": {"parallelism": {"lowerBound": 1, "upperBound": 1}},
            "b2": {"parallelism": {"lowerBound": 1, "upperBound": 1}},
        });
        assert_eq!(body, expected);

        let mut lacked = rescalable();
        lacked.vertices.as_mut().unwrap().as_mut().unwrap()[0]
            .bounds
            .upper_bound = 9;
        let two = vec![Wanted {
            id: "a1".into(),
            parallelism: 2,
        }];
        let confirmed = Confirmed::rescale_for_test(lacked, two);
        assert!(confirmed.changes_nothing_now());
        assert_eq!(confirmed.what_changes(), "#1 Source, now 2, new 2");
        let confirmed = Confirmed::rescale_for_test(rescalable(), wanted.to_vec());
        assert!(!confirmed.changes_nothing_now());
    }

    #[test]
    fn a_rescale_is_judged_only_by_the_very_job_and_all_its_vertices() {
        let wanted = |id: &str, parallelism| Wanted {
            id: id.into(),
            parallelism,
        };
        let judge = |job: Option<&'static str>| {
            let (actions, _) = serve(move |request| {
                if request.ends_with("/resource-requirements") {
                    let body = r#"{"a1":{"parallelism":{"lowerBound":1,"upperBound":1}},
                        "b2":{"parallelism":{"lowerBound":1,"upperBound":1}}}"#;
                    return Some((200, body.into()));
                }
                job.map(|job| (200, job.into()))
            });
            let both = vec![wanted("a1", 1), wanted("b2", 1)];
            let confirmed = Confirmed::rescale_for_test(rescalable(), both);
            actions.rescaled(&confirmed, true, true)
        };
        macro_rules! job {
            ($name:literal, $start:literal, $source:literal, $sink:literal) => {
                Some(concat!(
                    r#"{"name":""#, $name, r#"","start-time":"#, $start,
                    r#","state":"RUNNING","vertices":[{"id":"a1","name":"Source","parallelism":"#,
                    $source,
                    r#","maxParallelism":9,"status":"RUNNING"},{"id":"b2","name":"Sink","parallelism":"#,
                    $sink,
                    r#","maxParallelism":9,"status":"RUNNING"}]}"#
                ))
            };
        }
        let lowered = judge(job!("orders", 7, 1, 1));
        assert!(matches!(lowered, Progress::Succeeded(_)), "{lowered:?}");
        assert_eq!(judge(job!("orders", 7, 1, 2)), Progress::Running);
        assert_eq!(judge(job!("orders", 7, 2, 1)), Progress::Running);
        for other in [job!("payments", 7, 1, 1), job!("orders", 8, 1, 1), None] {
            assert!(matches!(judge(other), Progress::Unknown(_)));
        }
    }

    /// Stops a job. Each answer about the request comes from `asked`, and about the job from
    /// `jobs`, whose last one stays. `None` hangs up.
    fn stop(
        asked: &'static str,
        jobs: &'static [Option<&'static str>],
    ) -> (Vec<Progress>, Requests) {
        let (count, was_asked) = (Mutex::new(0), Mutex::new(false));
        run_logged(Action::Stop, false, move |request| {
            if request.starts_with("POST") {
                return accepted();
            }
            if request == format!("GET /jobs/{JID}/savepoints/{TRIGGER}") {
                // As a cluster that shuts down with the job, it answers this once.
                if std::mem::replace(&mut *was_asked.lock().unwrap(), true) {
                    return None;
                }
                let body = format!(r#"{{"status":{{"id":"COMPLETED"}},"operation":{asked}}}"#);
                return Some((200, body));
            }
            let mut count = count.lock().unwrap();
            let state = jobs[(*count).min(jobs.len() - 1)]?;
            *count += 1;
            let body = format!(
                r#"{{"name":"orders","state":"{state}","start-time":7,"job-type":"STREAMING"}}"#
            );
            Some((200, body))
        })
    }

    const LOCATION: &str = r#"{"location":"s3://sp/1"}"#;

    #[test]
    fn a_stop_has_succeeded_only_once_the_job_finished() {
        let (seen, requests) = stop(LOCATION, &[Some("RUNNING"), Some("FINISHED")]);
        let saved = Progress::Saved {
            location: "s3://sp/1".into(),
            job_state: "RUNNING".into(),
        };
        let succeeded = Progress::Succeeded("s3://sp/1".into());
        assert_eq!(seen, [Progress::Running, saved, succeeded]);

        let requests = requests.lock().unwrap();
        let body = requests[0]
            .strip_prefix(&format!("POST /jobs/{JID}/stop "))
            .unwrap();
        let expected = serde_json::json!({
            "targetDirectory": "s3://sp",
            "drain": false,
            "formatType": "CANONICAL",
            "triggerId": TRIGGER,
        });
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            expected
        );
        assert_eq!(requests.iter().filter(|r| r.starts_with("POST")).count(), 1);
    }

    #[test]
    fn the_place_of_the_savepoint_survives_a_cluster_that_shuts_down_with_the_job() {
        let (seen, _) = stop(LOCATION, &[Some("RUNNING"), None]);
        let gone = Progress::Saved {
            location: "s3://sp/1".into(),
            job_state: "unknown".into(),
        };
        // `serve` hangs up on the second question about the job.
        assert_eq!(seen[2], gone);
    }

    #[test]
    fn a_stop_whose_tasks_have_failed_does_not_just_run() {
        let ask = |job_state: &'static str, statuses: [&'static str; 2]| {
            let (actions, _) = serve(move |request| {
                let vertices = statuses.map(|status| {
                    serde_json::json!({"id": "v", "name": "v", "parallelism": 1,
                        "maxParallelism": 128, "status": status})
                });
                let body = if request.contains("/savepoints/") {
                    serde_json::json!({"status": {"id": "IN_PROGRESS"}, "operation": null})
                } else {
                    serde_json::json!({"name": "orders", "state": job_state, "start-time": 7,
                        "vertices": vertices})
                };
                Some((200, body.to_string()))
            });
            actions.ask(&Confirmed::for_test(Action::Stop, TRIGGER, false), true)
        };
        for statuses in [["FAILED", "FAILED"], ["FINISHED", "FAILED"]] {
            assert!(matches!(ask("RUNNING", statuses), Progress::Waiting(_)));
        }
        for (job_state, statuses) in [
            ("RUNNING", ["FAILED", "RUNNING"]),
            ("RUNNING", ["FINISHED", "FINISHED"]),
            ("RESTARTING", ["FAILED", "FAILED"]),
        ] {
            assert_eq!(ask(job_state, statuses), Progress::Running);
        }
    }

    #[test]
    fn the_state_of_another_job_under_the_same_id_proves_nothing() {
        for job in [
            r#"{"name":"orders","state":"FINISHED","start-time":8,"job-type":"STREAMING"}"#,
            r#"{"name":"payments","state":"FAILED","start-time":7,"job-type":"STREAMING"}"#,
        ] {
            let (actions, _) = serve(move |_| Some((200, job.into())));
            let seen = actions.stopped(&facts().target, "s3://sp/1");
            let saved = Progress::Saved {
                location: "s3://sp/1".into(),
                job_state: "unknown".into(),
            };
            assert_eq!(seen, saved);
        }
    }

    #[test]
    fn the_state_after_a_failed_stop_is_not_read_at_once() {
        let (mut actions, _) = serve(|_| None);
        actions.pause = Duration::from_millis(20);
        let failure = r#"{"status":{"id":"COMPLETED"},
            "operation":{"failure-cause":{"class":"X","stack-trace":"boom"}}}"#;
        let started = std::time::Instant::now();
        actions.outcome(Action::Stop, &facts().target, failure);
        assert!(started.elapsed() >= actions.pause * 4);
    }

    #[test]
    fn a_stop_that_ends_otherwise_is_a_failure() {
        for state in ["FAILED", "CANCELED"] {
            let jobs: &'static [_] = if state == "FAILED" {
                &[Some("FAILED")]
            } else {
                &[Some("CANCELED")]
            };
            let (seen, _) = stop(LOCATION, jobs);
            let Progress::Failed { cause, job_state } = &seen[1] else {
                panic!("{seen:?}");
            };
            assert!(cause.contains("s3://sp/1") && job_state == state);
        }
        let failure = r#"{"failure-cause":{"class":"X","stack-trace":"boom"}}"#;
        let (seen, _) = stop(failure, &[Some("FINISHED")]);
        assert!(matches!(&seen[1], Progress::Failed { cause, .. } if cause == "boom"));
        let (seen, _) = stop("{}", &[Some("FINISHED")]);
        assert!(matches!(seen[1], Progress::Unknown(_)), "no proof");
    }

    #[test]
    fn trigger_ids_have_the_form_flink_expects_and_differ() {
        let (a, b) = (new_trigger_id().unwrap(), new_trigger_id().unwrap());
        assert!(a.len() == 32 && a.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }
}
