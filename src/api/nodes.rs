use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;

use anyhow::{Context, bail};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::{Client, ConfigEntry, Metric, set_options, without_credentials};

/// A process of the cluster: its files, threads, configuration and metrics can be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Node {
    JobManager,
    TaskManager(String),
}

impl Node {
    pub fn label(&self) -> &str {
        match self {
            Node::JobManager => "JobManager",
            Node::TaskManager(id) => id,
        }
    }

    pub(super) fn path(&self) -> String {
        match self {
            Node::JobManager => "/jobmanager".to_owned(),
            Node::TaskManager(id) => format!("/taskmanagers/{id}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeTab {
    Log,
    Stdout,
    LogList,
    /// A file picked from the log list.
    LogFile(String),
    ThreadDump,
    /// The JobManager's; Flink has no such page for a TaskManager, nor an Environment.
    Configuration,
    Environment,
    Metrics,
}

static JOBMANAGER_TABS: [NodeTab; 7] = [
    NodeTab::Log,
    NodeTab::Stdout,
    NodeTab::LogList,
    NodeTab::ThreadDump,
    NodeTab::Configuration,
    NodeTab::Environment,
    NodeTab::Metrics,
];
static TASKMANAGER_TABS: [NodeTab; 5] = [
    NodeTab::Log,
    NodeTab::Stdout,
    NodeTab::LogList,
    NodeTab::ThreadDump,
    NodeTab::Metrics,
];

impl NodeTab {
    pub fn all(node: &Node) -> &'static [Self] {
        match node {
            Node::JobManager => &JOBMANAGER_TABS,
            Node::TaskManager(_) => &TASKMANAGER_TABS,
        }
    }

    /// Whether `f` may reload it over and over. A configuration does not change, and
    /// metrics reload anyway.
    pub fn can_follow(&self) -> bool {
        self.is_log() || *self == Self::ThreadDump
    }

    /// Whether the newest text is at the end.
    pub fn is_log(&self) -> bool {
        matches!(self, Self::Log | Self::Stdout | Self::LogFile(_))
    }
}

pub enum NodeContent {
    Text(NodeText),
    /// With the profiler's results, or `None` when profiling is off or did not answer.
    Files(Vec<LogFile>, Option<Vec<Profile>>),
    Configuration(BTreeMap<String, String>),
    /// With the uploaded jars, or `None` when the cluster takes none or did not answer.
    Environment(Environment, Option<Vec<Jar>>),
    Metrics(NodeMetrics),
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Jar {
    pub name: String,
    pub uploaded: i64,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Jars {
    files: Vec<Jar>,
}

/// One run of the async profiler; its result is an HTML file.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Profile {
    pub status: String,
    pub mode: String,
    pub trigger_time: i64,
    /// In seconds.
    pub duration: i64,
    pub message: Option<String>,
    pub output_file: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Profiles {
    profiling_list: Vec<Profile>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Environment {
    pub jvm: Jvm,
    pub classpath: Vec<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Jvm {
    pub version: String,
    pub arch: String,
    pub options: Vec<String>,
}

/// Values by metric name. Which ones exist depends on the Flink version, the garbage
/// collector and the kind of node.
#[derive(Debug, Default)]
pub struct NodeMetrics(BTreeMap<String, String>);

const GARBAGE_COLLECTOR: &str = "Status.JVM.GarbageCollector.";

impl NodeMetrics {
    #[cfg(test)]
    pub fn new<'a>(metrics: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let owned = |(name, value): (&str, &str)| (name.to_owned(), value.to_owned());
        Self(metrics.into_iter().map(owned).collect())
    }

    pub fn has(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }

    pub fn integer(&self, name: &str) -> Option<i64> {
        self.0.get(name)?.parse().ok()
    }

    pub fn number(&self, name: &str) -> Option<f64> {
        let value: f64 = self.0.get(name)?.parse().ok()?;
        value.is_finite().then_some(value)
    }

    /// `All`, which sums up the others, comes first by its name.
    pub fn garbage_collectors(&self) -> BTreeSet<&str> {
        self.0
            .keys()
            .filter_map(|name| name.strip_prefix(GARBAGE_COLLECTOR)?.split('.').next())
            .collect()
    }
}

pub struct NodeText {
    pub text: String,
    /// Size of the whole file; larger than `text` when only its end was kept.
    pub total_bytes: u64,
}

#[derive(Debug, Deserialize)]
pub struct LogFile {
    pub name: String,
    pub size: u64,
    pub mtime: i64,
}

#[derive(Deserialize)]
struct LogFiles {
    logs: Vec<LogFile>,
}

#[derive(Deserialize)]
struct ThreadDump {
    #[serde(rename = "threadInfos")]
    thread_infos: Vec<ThreadInfo>,
}

#[derive(Deserialize)]
struct ThreadInfo {
    #[serde(rename = "stringifiedThreadInfo")]
    stringified: String,
}

/// Flink serves logs whole, without range requests, so a large file is read to the end
/// and only this much of its tail is kept.
pub(super) const TEXT_TAIL_BYTES: usize = 16 << 20;
/// Replaces ureq's default 10 MB cap on a JSON body, which a TaskManager with many more
/// threads than the 1.4 MB dump seen on 2.2.1 could pass; it remains a guard against an
/// unbounded body.
const THREAD_DUMP_MAX_BYTES: u64 = 256 << 20;

impl Client {
    pub fn node_content(&self, node: &Node, tab: &NodeTab) -> Result<NodeContent, String> {
        let base = node.path();
        let result = match tab {
            NodeTab::Log => self.text(&format!("{base}/log")),
            NodeTab::Stdout => self.text(&format!("{base}/stdout")),
            NodeTab::LogFile(name) => self.text(&format!("{base}/logs/{}", encode_segment(name))),
            NodeTab::LogList => self.get::<LogFiles>(&format!("{base}/logs")).map(|files| {
                let profiles = self.optional::<Profiles>(&format!("{base}/profiler"));
                let profiles = profiles.map(|profiles| profiles.profiling_list);
                NodeContent::Files(files.logs, profiles)
            }),
            NodeTab::ThreadDump => self.thread_dump(&format!("{base}/thread-dump")),
            NodeTab::Configuration => self
                .get::<Vec<ConfigEntry>>(&format!("{base}/config"))
                .map(|entries| NodeContent::Configuration(set_options(entries))),
            NodeTab::Environment => self.get(&format!("{base}/environment")).map(|environment| {
                let jars = self.optional::<Jars>("/jars").map(|jars| jars.files);
                NodeContent::Environment(environment, jars)
            }),
            NodeTab::Metrics => self
                .node_metrics(&format!("{base}/metrics"))
                .map(NodeContent::Metrics),
        };
        result.map_err(|error| error_message(node, tab, &error))
    }

    /// For what is shown beside something more important, which it must not hide by
    /// failing. Flink answers 404 for a feature that is turned off.
    fn optional<T: DeserializeOwned>(&self, path: &str) -> Option<T> {
        self.get(path).ok()
    }

    /// Asks for the names first, since the garbage collectors are part of them. Flink
    /// collects a node's metrics only once someone asks, so the first list is empty.
    fn node_metrics(&self, path: &str) -> anyhow::Result<NodeMetrics> {
        let names: Vec<Metric> = self.get(path)?;
        let names: Vec<&str> = names
            .iter()
            .map(|metric| metric.id.as_str())
            .filter(|id| id.starts_with("Status."))
            .collect();
        if names.is_empty() {
            bail!(
                "Flink has no metrics for this node: it has not collected them yet, or the node \
                 is gone. Trying again..."
            );
        }
        let query: Vec<String> = names.iter().map(|name| encode_segment(name)).collect();
        let values: Vec<Metric> = self.get(&format!("{path}?get={}", query.join(",")))?;
        Ok(NodeMetrics(
            values.into_iter().map(|m| (m.id, m.value)).collect(),
        ))
    }

    fn text(&self, path: &str) -> anyhow::Result<NodeContent> {
        let url = format!("{}{path}", self.base_url);
        let mut response = self
            .agent
            .get(&url)
            .call()
            .with_context(|| format!("GET {}", without_credentials(&url)))?;
        let (tail, total_bytes) =
            read_tail(response.body_mut().as_reader(), TEXT_TAIL_BYTES, |_| Ok(()))
                .with_context(|| format!("GET {}", without_credentials(&url)))?;
        Ok(NodeContent::Text(NodeText {
            text: printable(&String::from_utf8_lossy(&tail)),
            total_bytes,
        }))
    }

    /// Every thread as Flink writes it, its name first.
    pub fn threads(&self, taskmanager: &str) -> anyhow::Result<Vec<String>> {
        let node = Node::TaskManager(taskmanager.to_owned());
        let dump = self.read_thread_dump(&format!("{}/thread-dump", node.path()))?;
        let threads = dump.thread_infos.into_iter();
        Ok(threads.map(|thread| thread.stringified).collect())
    }

    fn read_thread_dump(&self, path: &str) -> anyhow::Result<ThreadDump> {
        let url = format!("{}{path}", self.base_url);
        self.agent
            .get(&url)
            .call()
            .and_then(|mut response| {
                response
                    .body_mut()
                    .with_config()
                    .limit(THREAD_DUMP_MAX_BYTES)
                    .read_json()
            })
            .with_context(|| format!("GET {}", without_credentials(&url)))
    }

    fn thread_dump(&self, path: &str) -> anyhow::Result<NodeContent> {
        let dump = self.read_thread_dump(path)?;
        let text: Vec<&str> = dump
            .thread_infos
            .iter()
            .map(|thread| thread.stringified.trim_end())
            .collect();
        let text = printable(&text.join("\n\n"));
        Ok(NodeContent::Text(NodeText {
            total_bytes: text.len() as u64,
            text,
        }))
    }
}

/// Tabs become spaces and other control characters are dropped: written to the terminal
/// as they are, an escape sequence in a log line would move the cursor or recolor the
/// screen.
pub fn printable(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\t' => out.push_str("    "),
            '\n' => out.push(ch),
            ch if ch.is_control() => {}
            ch => out.push(ch),
        }
    }
    out
}

pub fn log_error(node: &Node, error: &anyhow::Error) -> String {
    error_message(node, &NodeTab::Log, error)
}

/// For a file, 404 is the JobManager's answer when it is missing and 500 the
/// TaskManager's on 2.2.1. The log list and thread dump have no such meaning for them.
fn error_message(node: &Node, tab: &NodeTab, error: &anyhow::Error) -> String {
    match error.downcast_ref::<ureq::Error>() {
        Some(ureq::Error::StatusCode(status @ (404 | 500))) if tab.is_log() => format!(
            "{} answered HTTP {status} for this file. Flink serves log files only when \
             it logs to files; in containers it usually logs to the console, so read \
             it with `docker logs` or `kubectl logs`.",
            node.label()
        ),
        _ => format!("{error:#}"),
    }
}

/// Reads everything but keeps only the last `keep` bytes, cut at a line start so the
/// first line shown is whole.
pub(super) fn read_tail(
    mut reader: impl Read,
    keep: usize,
    mut on_progress: impl FnMut(u64) -> std::io::Result<()>,
) -> std::io::Result<(Vec<u8>, u64)> {
    let mut kept = Vec::new();
    let mut total = 0u64;
    let mut chunk = vec![0u8; 64 << 10];
    loop {
        let read = reader.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        total += read as u64;
        on_progress(total)?;
        kept.extend_from_slice(&chunk[..read]);
        // Trimming only past twice the budget keeps the copying amortized.
        if kept.len() > 2 * keep {
            kept.drain(..kept.len() - keep);
        }
    }
    if kept.len() > keep {
        kept.drain(..kept.len() - keep);
    }
    if (kept.len() as u64) < total
        && let Some(newline) = kept.iter().position(|&byte| byte == b'\n')
    {
        kept.drain(..=newline);
    }
    Ok((kept, total))
}

/// Log file names come from the server's own list; this keeps one that holds a space or
/// a slash from changing the request path.
pub(super) fn encode_segment(name: &str) -> String {
    name.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(byte).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::serve;

    #[test]
    fn asks_for_the_metrics_a_node_has_and_says_when_there_are_none_yet() {
        let tab = NodeTab::Metrics;
        let node = Node::TaskManager("tm".into());
        let warm = serve(&[
            (
                "/taskmanagers/tm/metrics",
                r#"[{"id":"Status.JVM.CPU.Load"},{"id":"custom"},
                    {"id":"Status.JVM.GarbageCollector.G1_Young_Generation.Count"}]"#,
            ),
            (
                "/taskmanagers/tm/metrics?get=Status.JVM.CPU.Load,Status.JVM.GarbageCollector.G1_Young_Generation.Count",
                r#"[{"id":"Status.JVM.CPU.Load","value":"0.5"},
                    {"id":"Status.JVM.GarbageCollector.G1_Young_Generation.Count","value":"4"}]"#,
            ),
        ]);
        let Ok(NodeContent::Metrics(metrics)) = warm.node_content(&node, &tab) else {
            panic!("expected metrics");
        };
        assert_eq!(metrics.number("Status.JVM.CPU.Load"), Some(0.5));
        assert!(metrics.garbage_collectors().contains("G1_Young_Generation"));

        let cold = serve(&[("/taskmanagers/tm/metrics", "[]")]);
        let error = cold.node_content(&node, &tab).err().unwrap();
        assert!(error.contains("no metrics"), "{error}");
    }

    #[test]
    fn parses_configuration_and_environment() {
        let client = serve(&[
            (
                "/jobmanager/config",
                r#"[{"key":"b","value":"2"},{"key":"a","value":"1"},{"key":"c","value":null}]"#,
            ),
            (
                "/jobmanager/environment",
                r#"{"jvm":{"version":"17","arch":"aarch64","options":["-Xmx1g"]},"classpath":["a.jar"]}"#,
            ),
        ]);
        let load = |tab| client.node_content(&Node::JobManager, &tab);

        let Ok(NodeContent::Configuration(options)) = load(NodeTab::Configuration) else {
            panic!("expected the configuration");
        };
        assert_eq!(options.into_keys().collect::<Vec<_>>(), ["a", "b"]);
        let Ok(NodeContent::Environment(environment, None)) = load(NodeTab::Environment) else {
            panic!("expected the environment");
        };
        assert_eq!(environment.jvm.options, ["-Xmx1g"]);
    }

    #[test]
    fn a_failed_request_does_not_show_the_password_in_the_address() {
        // Nothing listens there.
        let client = Client::new(
            "http://admin:s3cret@127.0.0.1:9",
            std::time::Duration::from_secs(1),
            Default::default(),
        );
        let node = Node::TaskManager("tm".into());
        let errors = [
            client.node_content(&node, &NodeTab::Log).err(),
            client.node_content(&node, &NodeTab::ThreadDump).err(),
            client.threads("tm").err().map(|e| format!("{e:#}")),
        ];
        for error in errors.map(Option::unwrap) {
            assert!(
                error.contains("GET ") && !error.contains("s3cret"),
                "{error}"
            );
        }
    }

    #[test]
    fn read_tail_keeps_whole_lines_from_the_end() {
        let text = b"first\nsecond\nthird\n";
        assert_eq!(
            read_tail(&text[..], 100, |_| Ok(())).unwrap(),
            (text.to_vec(), 19)
        );
        assert_eq!(
            read_tail(&text[..], 8, |_| Ok(())).unwrap(),
            (b"third\n".to_vec(), 19)
        );
    }

    #[test]
    fn printable_drops_escape_sequences_but_keeps_lines() {
        assert_eq!(printable("a\tb\r\n\u{1b}[31mred\n"), "a    b\n[31mred\n");
    }

    #[test]
    fn console_hint_only_for_file_tabs() {
        let error = || anyhow::Error::from(ureq::Error::StatusCode(500));
        let node = Node::TaskManager("tm-1".to_owned());
        assert!(error_message(&node, &NodeTab::Log, &error()).contains("kubectl logs"));
        let dump = error_message(&node, &NodeTab::ThreadDump, &error());
        assert!(!dump.contains("kubectl logs"), "{dump}");
    }

    #[test]
    fn encode_segment_escapes_path_characters() {
        assert_eq!(
            encode_segment("flink--taskexecutor-0.log"),
            "flink--taskexecutor-0.log"
        );
        assert_eq!(encode_segment("a b/../c"), "a%20b%2F..%2Fc");
    }

    #[test]
    fn parses_log_list_and_thread_dump() {
        let files: LogFiles = serde_json::from_str(
            r#"{"logs":[{"name":"flink.log","size":43864,"mtime":1796802422926}]}"#,
        )
        .unwrap();
        assert_eq!(files.logs[0].size, 43864);
        let dump: ThreadDump = serde_json::from_str(
            r#"{"threadInfos":[{"threadName":"main","stringifiedThreadInfo":"\"main\" Id=1\n"}]}"#,
        )
        .unwrap();
        assert_eq!(dump.thread_infos[0].stringified, "\"main\" Id=1\n");
    }
}
