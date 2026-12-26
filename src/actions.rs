//! Requests that change the cluster, apart from `api::Client`, which can only read. They
//! exist only with `--allow-actions`. `docs/design/actions.ko.md` numbers the requirements.

pub mod confirm;
pub mod desk;

use std::collections::BTreeMap;
use std::thread;
use std::time::Duration;

use rustls::crypto::aws_lc_rs;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use ureq::tls::TlsConfig;

use confirm::Confirmed;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Checkpoint,
}

impl Action {
    pub fn title(self) -> &'static str {
        match self {
            Self::Checkpoint => "Trigger a checkpoint",
        }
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
/// sent only if nothing here changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Facts {
    pub target: Target,
    pub state: String,
    pub job_type: String,
    /// `Err` when it could not be read, `Ok(None)` when none is configured.
    pub cluster_id: Result<Option<String>, String>,
    /// `None` when the job takes no checkpoints.
    pub tolerable_failures: Option<i64>,
}

impl Facts {
    /// Why the action cannot be offered.
    pub fn refusal(&self, action: Action) -> Option<String> {
        match action {
            Action::Checkpoint if self.job_type != "STREAMING" => {
                Some("Only a streaming job takes checkpoints.".into())
            }
            Action::Checkpoint if self.state != "RUNNING" => Some(format!(
                "The job is {}. Only a RUNNING job can take a checkpoint.",
                self.state
            )),
            Action::Checkpoint if self.tolerable_failures.is_none() => {
                Some("Checkpoints are off for this job.".into())
            }
            Action::Checkpoint => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    Sending,
    Running,
    /// Whether Flink received or finished it cannot be told. Never shown as a failure.
    Unknown(String),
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
}

#[derive(Deserialize)]
struct CheckpointConfigAnswer {
    interval: i64,
    tolerable_failed_checkpoints: i64,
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

    pub fn facts(&self, jid: &str) -> Result<Facts, String> {
        if jid.is_empty() || !jid.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!("{jid:?} is not a job id"));
        }
        let job: JobAnswer = self.read(&format!("/jobs/{jid}"))?;
        let tolerable_failures = match self.get(&format!("/jobs/{jid}/checkpoints/config"))? {
            // Flink's answer for a job without a checkpoint coordinator.
            (404, _) => None,
            answer => {
                let config: CheckpointConfigAnswer = parse(answer)?;
                let is_on = config.interval > 0 && config.interval != i64::MAX;
                is_on.then_some(config.tolerable_failed_checkpoints)
            }
        };
        let options = self.read::<Vec<OptionAnswer>>("/jobmanager/config");
        Ok(Facts {
            target: Target {
                jid: jid.to_owned(),
                name: job.name,
                start_time: job.start_time,
            },
            state: job.state,
            job_type: job.job_type,
            cluster_id: options.map(cluster_id),
            tolerable_failures,
        })
    }

    /// Sends the request once, then asks how it went until that is certain or `report`
    /// returns false.
    pub fn run(&self, confirmed: &Confirmed, report: impl Fn(Progress) -> bool) {
        let jid = &confirmed.target().jid;
        let trigger_id = confirmed.trigger_id();
        let sent = self.send(confirmed);
        let accepted = sent == Progress::Running;
        if !report(sent.clone()) || sent.is_final() {
            return;
        }
        for attempt in 0.. {
            thread::sleep(self.pause * pause_factor(attempt));
            let progress = match self.get(&status_path(confirmed.action(), jid, trigger_id)) {
                Ok((200, body)) => self.outcome(jid, &body),
                // Also the answer of a JobManager that took over and never heard of it.
                Ok((404, _)) if accepted => {
                    Progress::Unknown("Flink no longer knows this request".into())
                }
                Ok((404, _)) => Progress::Unknown("Flink does not know this request".into()),
                Ok((status, _)) => Progress::Unknown(format!("Flink answered {status}")),
                Err(error) => Progress::Unknown(error),
            };
            let is_final = progress.is_final();
            if !report(progress) || is_final {
                return;
            }
        }
    }

    fn send(&self, confirmed: &Confirmed) -> Progress {
        let trigger_id = confirmed.trigger_id();
        let (path, body) = match confirmed.action() {
            Action::Checkpoint => (
                format!("/jobs/{}/checkpoints", confirmed.target().jid),
                serde_json::json!({"checkpointType": "CONFIGURED", "triggerId": trigger_id}),
            ),
        };
        let answer = self
            .agent
            .post(format!("{}{path}", self.base_url))
            .send_json(body)
            .and_then(|mut response| {
                let status = response.status().as_u16();
                Ok((status, response.body_mut().read_to_string()?))
            });
        match answer {
            Ok((202, body)) => match serde_json::from_str::<Accepted>(&body) {
                Ok(accepted) if accepted.request_id == trigger_id => Progress::Running,
                _ => Progress::Unknown("the answer does not name this request".into()),
            },
            // A refusal of this request says nothing about the earlier one. 408 can come
            // from something between flinktop and Flink that had already passed it on.
            Ok((status @ 300..=499, body)) if !confirmed.is_resend() && status != 408 => {
                Progress::Rejected {
                    why: format!("{status} {}", first_error(&body)),
                    job_state: self.job_state(&confirmed.target().jid),
                }
            }
            Ok((status, body)) => Progress::Unknown(format!("{status} {}", first_error(&body))),
            Err(error) => Progress::Unknown(error.to_string()),
        }
    }

    /// Flink says `COMPLETED` of a failed action too.
    fn outcome(&self, jid: &str, body: &str) -> Progress {
        let answer: StatusAnswer = match serde_json::from_str(body) {
            Ok(answer) => answer,
            Err(error) => return Progress::Unknown(format!("unexpected answer: {error}")),
        };
        match (answer.status.id.as_str(), answer.operation) {
            ("IN_PROGRESS", _) => Progress::Running,
            (
                "COMPLETED",
                Some(Operation {
                    failure: Some(failure),
                    ..
                }),
            ) => Progress::Failed {
                cause: failure
                    .stack_trace
                    .or(failure.class)
                    .unwrap_or_else(|| "Flink gave no reason".into()),
                job_state: self.job_state(jid),
            },
            (
                "COMPLETED",
                Some(Operation {
                    checkpoint_id: Some(id),
                    ..
                }),
            ) => Progress::Succeeded(format!("checkpoint {id}")),
            _ => Progress::Unknown("Flink reports neither a result nor a failure".into()),
        }
    }

    fn job_state(&self, jid: &str) -> String {
        self.read::<JobAnswer>(&format!("/jobs/{jid}"))
            .map_or_else(|_| "unknown".into(), |job| job.state)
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
    }
}

/// Flink 2.0 logs an error for each question about a request it does not know, so a long
/// wait asks less often.
fn pause_factor(attempt: u32) -> u32 {
    if attempt < 10 { 1 } else { 15 }
}

fn cluster_id(options: Vec<OptionAnswer>) -> Option<String> {
    let mut set: BTreeMap<_, _> = options.into_iter().map(|o| (o.key, o.value)).collect();
    [
        "kubernetes.cluster-id",
        "yarn.application.id",
        "high-availability.cluster-id",
    ]
    .iter()
    .find_map(|key| set.remove(*key).flatten())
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
        let (seen, requests) = run_logged(is_resend, reply);
        (seen, posts(&requests))
    }

    fn run_logged(
        is_resend: bool,
        reply: impl Fn(&str) -> Option<(u16, String)> + Send + 'static,
    ) -> (Vec<Progress>, Requests) {
        let (actions, requests) = serve(reply);
        let seen = Mutex::new(Vec::new());
        actions.run(&Confirmed::for_test(TRIGGER, is_resend), |progress| {
            let mut seen = seen.lock().unwrap();
            seen.push(progress);
            seen.len() < 3
        });
        (seen.into_inner().unwrap(), requests)
    }

    #[test]
    fn asks_about_the_very_id_it_sent_until_the_end_is_known() {
        let asked = Mutex::new(0);
        let (seen, requests) = run_logged(false, move |request| {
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

    #[test]
    fn names_the_cluster_by_what_runs_it() {
        let id = |options: &[(&str, &str)]| {
            let option = |(key, value): &(&str, &str)| OptionAnswer {
                key: (*key).into(),
                value: Some((*value).into()),
            };
            cluster_id(options.iter().map(option).collect())
        };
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
            let (actions, _) = serve(move |request| match request {
                r if r.ends_with(JID) => Some((200, job.into())),
                r if r.ends_with("/checkpoints/config") => Some((
                    200,
                    r#"{"interval":2000,"tolerable_failed_checkpoints":0}"#.into(),
                )),
                r if r.ends_with("/jobmanager/config") => Some((
                    200,
                    r#"[{"key":"kubernetes.cluster-id","value":"prod"}]"#.into(),
                )),
                _ => None,
            });
            actions.facts(JID)
        };

        let known =
            read(r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"STREAMING"}"#);
        let expected = Facts {
            cluster_id: Ok(Some("prod".into())),
            ..facts()
        };
        assert_eq!(known, Ok(expected));
        assert!(read(r#"{"name":"orders","state":"RUNNING","job-type":"STREAMING"}"#).is_err());
    }

    #[test]
    fn unreadable_checkpoint_settings_are_not_taken_for_a_value() {
        let read = |status: u16, config: &'static str| {
            let (actions, _) = serve(move |request| {
                if request.contains("/jobmanager/") {
                    return Some((503, String::new()));
                }
                if request.contains("/checkpoints/config") {
                    return Some((status, config.into()));
                }
                let job =
                    r#"{"name":"orders","state":"RUNNING","start-time":7,"job-type":"STREAMING"}"#;
                Some((200, job.into()))
            });
            actions.facts(JID)
        };
        let off = |facts: Result<Facts, String>| facts.unwrap().tolerable_failures.is_none();

        let on = read(200, r#"{"interval":2000,"tolerable_failed_checkpoints":2}"#).unwrap();
        assert_eq!(on.tolerable_failures, Some(2));
        assert!(on.cluster_id.is_err(), "unread is not unset");
        assert!(off(read(404, "{}")));
        assert!(off(read(
            200,
            r#"{"interval":9223372036854775807,"tolerable_failed_checkpoints":0}"#
        )));
        assert!(off(read(
            200,
            r#"{"interval":0,"tolerable_failed_checkpoints":0}"#
        )));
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
        assert!(actions.facts("../jobs/x").is_err());
        assert!(actions.facts("").is_err());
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
    fn trigger_ids_have_the_form_flink_expects_and_differ() {
        let (a, b) = (new_trigger_id().unwrap(), new_trigger_id().unwrap());
        assert!(a.len() == 32 && a.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }
}
