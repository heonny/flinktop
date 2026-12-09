mod nodes;
mod vertex;

pub use nodes::{LogFile, Node, NodeContent, NodeTab};
pub use vertex::{LoadedPanel, PanelData, PanelWatch, SubtaskTimes, SubtaskWatermark, VertexTab};

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Context;
use serde::Deserialize;
use serde::de::DeserializeOwned;

// Fields default so that a field renamed or dropped in another Flink version degrades
// to an empty cell instead of failing the whole refresh. An explicit `null` still fails.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct ClusterOverview {
    pub flink_version: String,
    pub taskmanagers: u32,
    pub slots_total: u32,
    pub slots_available: u32,
    pub jobs_running: u32,
    pub jobs_finished: u32,
    pub jobs_cancelled: u32,
    pub jobs_failed: u32,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct Job {
    pub jid: String,
    pub name: String,
    pub state: String,
    pub start_time: i64,
    pub duration: i64,
    pub tasks: TaskCounts,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct TaskCounts {
    pub total: u32,
    pub running: u32,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct JobsOverview {
    jobs: Vec<Job>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct JobDetail {
    pub jid: String,
    pub name: String,
    pub state: String,
    pub duration: i64,
    /// Topological order, sources first: Flink's JobDetailsHandler walks
    /// `getVerticesTopologically()` when building this list.
    pub vertices: Vec<Vertex>,
    pub plan: Plan,
}

impl JobDetail {
    /// 1-based position in `vertices`, the number the UI shows for each vertex.
    pub fn vertex_number(&self, vertex_id: &str) -> Option<usize> {
        self.vertices
            .iter()
            .position(|v| v.id == vertex_id)
            .map(|i| i + 1)
    }

    /// One line per chained operator; a vertex the plan does not describe shows its name.
    pub fn operator_tree<'a>(&'a self, vertex: &'a Vertex) -> Vec<&'a str> {
        let lines: Vec<&str> = self
            .plan
            .nodes
            .iter()
            .find(|node| node.id == vertex.id)
            .map(|node| {
                node.description
                    .split("<br/>")
                    .filter(|l| !l.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        if lines.is_empty() {
            vec![vertex.name.as_str()]
        } else {
            lines
        }
    }

    pub fn inputs_of(&self, vertex_id: &str) -> &[PlanInput] {
        self.plan
            .nodes
            .iter()
            .find(|node| node.id == vertex_id)
            .map_or(&[], |node| &node.inputs)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Vertex {
    pub id: String,
    pub name: String,
    pub parallelism: u32,
    pub status: String,
    #[serde(rename = "maxParallelism")]
    pub max_parallelism: i64,
    #[serde(rename = "start-time")]
    pub start_time: i64,
    #[serde(rename = "end-time")]
    pub end_time: i64,
    pub duration: i64,
    /// Subtask count per state, keyed by upper-case state name.
    pub tasks: BTreeMap<String, u32>,
    pub metrics: VertexTotals,
    #[serde(skip)]
    pub load: Option<VertexLoad>,
}

/// Totals since the vertex started, as the Web Dashboard's Bytes/Records Received and
/// Sent columns show them.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct VertexTotals {
    pub read_bytes: i64,
    pub read_records: i64,
    pub write_bytes: i64,
    pub write_records: i64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Plan {
    pub nodes: Vec<PlanNode>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct PlanNode {
    pub id: String,
    pub inputs: Vec<PlanInput>,
    /// The chained operators as the Web Dashboard's tree: one `<br/>`-separated line
    /// per operator, e.g. `Parse<br/>:- MapA<br/>+- MapB<br/>`.
    pub description: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct PlanInput {
    pub id: String,
    pub ship_strategy: String,
}

/// Busy and backpressure take the worst subtask because one hot subtask is the
/// bottleneck and an average would hide it; rates are summed over subtasks.
#[derive(Debug, Default, PartialEq)]
pub struct VertexLoad {
    pub busy_ratio: Option<f64>,
    pub backpressured_ratio: Option<f64>,
    pub records_in_per_sec: Option<f64>,
    pub records_out_per_sec: Option<f64>,
}

const LOAD_METRICS_QUERY: &str = "get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,\
numRecordsInPerSecond,numRecordsOutPerSecond&agg=max,sum";

#[derive(Deserialize)]
struct AggregatedMetric {
    id: String,
    max: Option<f64>,
    sum: Option<f64>,
}

impl From<Vec<AggregatedMetric>> for VertexLoad {
    fn from(metrics: Vec<AggregatedMetric>) -> Self {
        let find = |id: &str| metrics.iter().find(|m| m.id == id);
        let ms_per_sec_to_ratio = |ms: f64| ms / 1000.0;
        Self {
            busy_ratio: find("busyTimeMsPerSecond")
                .and_then(|m| m.max)
                .map(ms_per_sec_to_ratio),
            backpressured_ratio: find("backPressuredTimeMsPerSecond")
                .and_then(|m| m.max)
                .map(ms_per_sec_to_ratio),
            records_in_per_sec: find("numRecordsInPerSecond").and_then(|m| m.sum),
            records_out_per_sec: find("numRecordsOutPerSecond").and_then(|m| m.sum),
        }
    }
}

pub struct Checkpoints {
    pub config: CheckpointConfig,
    pub stats: CheckpointStats,
}

impl Checkpoints {
    /// Flink still answers both endpoints for a job without checkpointing; it reports
    /// `Long.MAX_VALUE` as the interval (observed on 2.0.0).
    pub fn is_enabled(&self) -> bool {
        let interval_set = self.config.interval > 0 && self.config.interval != i64::MAX;
        interval_set || self.stats.counts.total > 0
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointConfig {
    pub mode: String,
    pub interval: i64,
    pub timeout: i64,
    pub unaligned_checkpoints: bool,
    pub tolerable_failed_checkpoints: i64,
    pub state_backend: String,
    pub checkpoint_storage: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointStats {
    pub counts: CheckpointCounts,
    pub summary: CheckpointSummary,
    pub latest: LatestCheckpoints,
    /// Newest first.
    pub history: Vec<CheckpointEntry>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointCounts {
    pub total: u64,
    pub completed: u64,
    pub failed: u64,
    pub in_progress: u64,
    pub restored: u64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointSummary {
    pub end_to_end_duration: Aggregate,
    pub checkpointed_size: Aggregate,
}

/// Percentile fields are left out on purpose: Flink sends them as the string "NaN"
/// when there is no data yet (seen for a job without checkpointing).
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Aggregate {
    pub max: f64,
    pub avg: f64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct LatestCheckpoints {
    pub failed: Option<CheckpointEntry>,
    pub restored: Option<RestoredCheckpoint>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointEntry {
    pub id: u64,
    pub status: String,
    pub checkpoint_type: String,
    pub trigger_timestamp: i64,
    pub end_to_end_duration: i64,
    pub checkpointed_size: i64,
    pub num_subtasks: u32,
    pub num_acknowledged_subtasks: u32,
    pub failure_message: Option<String>,
    pub external_path: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct RestoredCheckpoint {
    pub id: u64,
    pub restore_timestamp: i64,
    pub is_savepoint: bool,
    pub external_path: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct TaskManagers {
    taskmanagers: Vec<TaskManager>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TaskManager {
    pub id: String,
    pub path: String,
    pub data_port: i64,
    /// Despite the name, the epoch millis of the last heartbeat; the Web Dashboard
    /// formats it as a date.
    #[serde(rename = "timeSinceLastHeartbeat")]
    pub last_heartbeat: i64,
    pub slots_number: i64,
    pub free_slots: i64,
    pub hardware: Hardware,
    pub memory_configuration: MemoryConfiguration,
    #[serde(skip)]
    pub load: Option<JvmLoad>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Hardware {
    pub cpu_cores: i64,
    pub physical_memory: i64,
    /// The JVM's maximum heap, which the Web Dashboard labels "JVM Heap Size".
    pub free_memory: i64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct MemoryConfiguration {
    pub framework_heap: i64,
    pub task_heap: i64,
    pub framework_off_heap: i64,
    pub task_off_heap: i64,
    pub network_memory: i64,
    pub managed_memory: i64,
    pub jvm_metaspace: i64,
    pub jvm_overhead: i64,
    pub total_process_memory: i64,
}

/// Live JVM figures of a JobManager or TaskManager.
#[derive(Debug, Default)]
pub struct JvmLoad {
    /// Share of the host's CPU the JVM uses, 0 to 1.
    pub cpu_load: Option<f64>,
    pub heap_used: Option<i64>,
    pub heap_max: Option<i64>,
    /// TaskManagers only.
    pub managed_used: Option<i64>,
}

const JVM_METRICS_QUERY: &str = "get=Status.JVM.CPU.Load,Status.JVM.Memory.Heap.Used,\
Status.JVM.Memory.Heap.Max,Status.Flink.Memory.Managed.Used";

/// Flink reports single-instance metric values as strings.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Metric {
    id: String,
    value: String,
}

impl From<Vec<Metric>> for JvmLoad {
    fn from(metrics: Vec<Metric>) -> Self {
        let find = |id: &str| {
            metrics
                .iter()
                .find(|m| m.id == id)
                .map(|m| m.value.as_str())
        };
        let bytes = |id: &str| find(id).and_then(|v| v.parse::<i64>().ok());
        Self {
            // The JVM reports -1 or NaN while it cannot measure the load yet.
            cpu_load: find("Status.JVM.CPU.Load")
                .and_then(|v| v.parse().ok())
                .filter(|load| (0.0..=1.0).contains(load)),
            heap_used: bytes("Status.JVM.Memory.Heap.Used"),
            heap_max: bytes("Status.JVM.Memory.Heap.Max"),
            managed_used: bytes("Status.Flink.Memory.Managed.Used"),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Exceptions {
    #[serde(rename = "exceptionHistory")]
    pub history: ExceptionHistory,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct ExceptionHistory {
    /// Newest first, as Flink returns them.
    pub entries: Vec<ExceptionEntry>,
    /// Flink keeps only the last `web.exception-history-size` failures.
    pub truncated: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ExceptionEntry {
    pub exception_name: String,
    pub stacktrace: String,
    pub timestamp: i64,
    /// `None` for a failure of the whole job rather than of one task.
    pub task_name: Option<String>,
    pub endpoint: Option<String>,
    pub failure_labels: BTreeMap<String, String>,
    /// Failures of other tasks caused by the same incident.
    pub concurrent_exceptions: Vec<ExceptionEntry>,
}

impl ExceptionEntry {
    /// The stack trace's first line, which carries the exception's message.
    pub fn summary(&self) -> &str {
        self.stacktrace
            .lines()
            .next()
            .filter(|line| !line.is_empty())
            .unwrap_or(&self.exception_name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobSection {
    Vertices,
    Checkpoints,
    Exceptions,
}

/// What the poller loads beyond the cluster and job overviews: the data of the open view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Focus {
    /// Nothing beyond the overviews.
    Overview,
    Cluster,
    /// The job's open section and, under the vertex table, the panel tab that needs
    /// data of its own.
    Job(Watch, Option<PanelWatch>),
}

/// Which job the poller loads in detail, and which part of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watch {
    pub jid: String,
    pub section: JobSection,
}

pub struct Snapshot {
    pub cluster: ClusterOverview,
    pub jobs: Vec<Job>,
    pub watched: Option<WatchedJob>,
    pub nodes: Option<Result<ClusterNodes, String>>,
}

pub struct ClusterNodes {
    /// `None` when the JobManager's metrics could not be read.
    pub jobmanager: Option<JvmLoad>,
    pub taskmanagers: Vec<TaskManager>,
}

/// Kept apart from the overview so a job that vanishes (404) or fails to load does not
/// freeze the cluster header and job list.
pub struct WatchedJob {
    pub watch: Watch,
    pub loaded: Result<LoadedJob, String>,
}

pub struct LoadedJob {
    pub detail: JobDetail,
    pub section: SectionData,
}

/// What the open section needs beyond the job detail. Vertex load lives on the
/// vertices themselves, so that section carries only the panel's data, when its tab
/// needs any.
#[expect(
    clippy::large_enum_variant,
    reason = "one value per refresh, so boxing would only add indirection"
)]
pub enum SectionData {
    Vertices(Option<LoadedPanel>),
    Checkpoints(Result<Checkpoints, String>),
    Exceptions(Result<Exceptions, String>),
}

pub struct Client {
    agent: ureq::Agent,
    base_url: String,
}

impl Client {
    pub fn new(base_url: &str, timeout: Duration) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            .build()
            .into();
        Self {
            agent,
            base_url: base_url.trim_end_matches('/').to_owned(),
        }
    }

    pub fn snapshot(&self, focus: &Focus) -> anyhow::Result<Snapshot> {
        let cluster = self.get("/overview")?;
        let mut jobs = self.get::<JobsOverview>("/jobs/overview")?.jobs;
        sort_jobs(&mut jobs);
        let watched = match focus {
            Focus::Job(watch, panel) => Some(self.watched_job(watch, panel.as_ref())),
            _ => None,
        };
        let nodes = (focus == &Focus::Cluster).then(|| {
            self.taskmanagers()
                .map(|taskmanagers| ClusterNodes {
                    jobmanager: self
                        .get::<Vec<Metric>>(&format!("/jobmanager/metrics?{JVM_METRICS_QUERY}"))
                        .ok()
                        .map(JvmLoad::from),
                    taskmanagers,
                })
                .map_err(|e| format!("{e:#}"))
        });
        Ok(Snapshot {
            cluster,
            jobs,
            watched,
            nodes,
        })
    }

    fn taskmanagers(&self) -> anyhow::Result<Vec<TaskManager>> {
        let mut taskmanagers = self.get::<TaskManagers>("/taskmanagers")?.taskmanagers;
        taskmanagers.sort_by(|a, b| a.id.cmp(&b.id));
        for tm in &mut taskmanagers {
            let path = format!("/taskmanagers/{}/metrics?{JVM_METRICS_QUERY}", tm.id);
            match self.get::<Vec<Metric>>(&path) {
                Ok(metrics) => tm.load = Some(JvmLoad::from(metrics)),
                Err(e) if is_bad_response(&e) => {}
                // A transport failure would repeat for every TaskManager, one timeout
                // each, so stop and show the list already fetched without the rest.
                Err(_) => break,
            }
        }
        Ok(taskmanagers)
    }

    fn watched_job(&self, watch: &Watch, panel: Option<&PanelWatch>) -> WatchedJob {
        let to_message = |e: anyhow::Error| format!("{e:#}");
        let with_load = watch.section == JobSection::Vertices;
        // Section data is fetched only after the detail succeeded: during an outage it
        // would add one more timeout before the screen can show the error.
        let loaded = self.job_detail(&watch.jid, with_load).map(|detail| {
            let section = match watch.section {
                JobSection::Vertices => SectionData::Vertices(panel.and_then(|panel| {
                    let data = self.vertex_panel(&watch.jid, panel)?.map_err(to_message);
                    Some(LoadedPanel {
                        watch: panel.clone(),
                        data,
                    })
                })),
                JobSection::Checkpoints => {
                    SectionData::Checkpoints(self.checkpoints(&watch.jid).map_err(to_message))
                }
                JobSection::Exceptions => SectionData::Exceptions(
                    self.get(&format!("/jobs/{}/exceptions", watch.jid))
                        .map_err(to_message),
                ),
            };
            LoadedJob { detail, section }
        });
        WatchedJob {
            watch: watch.clone(),
            loaded: loaded.map_err(to_message),
        }
    }

    fn checkpoints(&self, jid: &str) -> anyhow::Result<Checkpoints> {
        Ok(Checkpoints {
            config: self.get(&format!("/jobs/{jid}/checkpoints/config"))?,
            stats: self.get(&format!("/jobs/{jid}/checkpoints"))?,
        })
    }

    fn job_detail(&self, jid: &str, with_load: bool) -> anyhow::Result<JobDetail> {
        let mut detail: JobDetail = self.get(&format!("/jobs/{jid}"))?;
        if !with_load {
            return Ok(detail);
        }
        for vertex in &mut detail.vertices {
            let path = format!(
                "/jobs/{jid}/vertices/{}/subtasks/metrics?{LOAD_METRICS_QUERY}",
                vertex.id
            );
            vertex.load = match self.get::<Vec<AggregatedMetric>>(&path) {
                Ok(metrics) => Some(VertexLoad::from(metrics)),
                // One vertex the server answers oddly for shows blanks. A transport
                // failure aborts instead: retrying it per vertex would stack one timeout
                // per vertex and stall the poller.
                Err(e) if is_bad_response(&e) => None,
                Err(e) => return Err(e),
            };
        }
        Ok(detail)
    }

    fn get<T: DeserializeOwned>(&self, path: &str) -> anyhow::Result<T> {
        let url = format!("{}{path}", self.base_url);
        self.agent
            .get(&url)
            .call()
            .and_then(|mut response| response.body_mut().read_json())
            .with_context(|| format!("GET {url}"))
    }
}

fn is_bad_response(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<ureq::Error>(),
        Some(ureq::Error::StatusCode(_) | ureq::Error::Json(_))
    )
}

pub fn is_terminal_state(state: &str) -> bool {
    matches!(state, "FINISHED" | "CANCELED" | "FAILED")
}

fn sort_jobs(jobs: &mut [Job]) {
    jobs.sort_by_key(|job| (is_terminal_state(&job.state), Reverse(job.start_time)));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_jobs_overview_and_tolerates_unknown_and_missing_fields() {
        let body = r#"{"jobs":[
            {"jid":"a","name":"old-finished","state":"FINISHED","start-time":100,"duration":5,
             "tasks":{"total":2,"running":0,"finished":2},"new-field-from-future-flink":1},
            {"jid":"b","name":"new-running","state":"RUNNING","start-time":300,"duration":7,
             "tasks":{"total":4,"running":4}},
            {"jid":"c","name":"old-running","state":"RUNNING","start-time":200}
        ]}"#;

        let mut jobs = serde_json::from_str::<JobsOverview>(body).unwrap().jobs;
        sort_jobs(&mut jobs);

        let names: Vec<_> = jobs.iter().map(|j| j.name.as_str()).collect();
        assert_eq!(names, ["new-running", "old-running", "old-finished"]);
        assert_eq!(jobs[0].tasks.running, 4);
        assert_eq!(jobs[1].tasks.total, 0);
    }

    #[test]
    fn resolves_vertex_inputs_from_plan() {
        let body = r#"{"jid":"j","vertices":[{"id":"src","parallelism":1,
              "tasks":{"RUNNING":1,"FAILED":0},"metrics":{"write-records":42,"write-records-complete":true}},
              {"id":"map"}],
            "plan":{"nodes":[{"id":"map","inputs":[{"id":"src","ship_strategy":"HASH"}]},
                             {"id":"src","description":"Parse<br/>:- MapA<br/>+- MapB<br/>"}]}}"#;

        let detail: JobDetail = serde_json::from_str(body).unwrap();

        assert_eq!(detail.vertices[0].tasks["RUNNING"], 1);
        assert_eq!(detail.vertices[0].metrics.write_records, 42);
        assert!(detail.inputs_of("src").is_empty());
        assert_eq!(detail.inputs_of("map")[0].id, "src");
        assert_eq!(detail.inputs_of("map")[0].ship_strategy, "HASH");
        assert!(detail.inputs_of("unknown").is_empty());
        assert_eq!(
            detail.operator_tree(&detail.vertices[0]),
            ["Parse", ":- MapA", "+- MapB"]
        );
        assert_eq!(detail.operator_tree(&detail.vertices[1]), [""]);
    }

    #[test]
    fn parses_checkpoint_stats_with_nan_percentiles_and_null_latest() {
        let body = r#"{"counts":{"total":8,"completed":2,"failed":6,"in_progress":0,"restored":0},
            "summary":{"end_to_end_duration":{"min":0,"max":30,"avg":12,"p50":"NaN"},
                       "checkpointed_size":{"min":0,"max":8765,"avg":4000,"p99":"NaN"}},
            "latest":{"completed":null,"savepoint":null,"restored":null,
                      "failed":{"id":8,"status":"FAILED","failure_message":"Checkpoint expired before completing."}},
            "history":[{"id":8,"status":"FAILED","savepointFormat":null,"tasks":{}},
                       {"id":7,"status":"COMPLETED","external_path":"file:/chk-7"}]}"#;

        let stats: CheckpointStats = serde_json::from_str(body).unwrap();

        assert_eq!(stats.counts.failed, 6);
        assert_eq!(stats.summary.end_to_end_duration.max, 30.0);
        let failed = stats.latest.failed.unwrap();
        assert_eq!(
            failed.failure_message.as_deref(),
            Some("Checkpoint expired before completing.")
        );
        assert!(stats.latest.restored.is_none());
        assert_eq!(
            stats.history[1].external_path.as_deref(),
            Some("file:/chk-7")
        );
    }

    #[test]
    fn treats_max_interval_without_history_as_disabled() {
        let checkpoints = |interval, total| Checkpoints {
            config: CheckpointConfig {
                interval,
                ..Default::default()
            },
            stats: CheckpointStats {
                counts: CheckpointCounts {
                    total,
                    ..Default::default()
                },
                ..Default::default()
            },
        };

        assert!(!checkpoints(i64::MAX, 0).is_enabled());
        assert!(checkpoints(5_000, 0).is_enabled());
        assert!(checkpoints(i64::MAX, 3).is_enabled());
    }

    #[test]
    fn converts_aggregated_metrics_into_load() {
        let body = r#"[{"id":"busyTimeMsPerSecond","max":930.0,"sum":1200.0},
            {"id":"backPressuredTimeMsPerSecond","max":0.0,"sum":0.0},
            {"id":"numRecordsOutPerSecond","max":500.0,"sum":1500.0}]"#;

        let metrics: Vec<AggregatedMetric> = serde_json::from_str(body).unwrap();

        assert_eq!(
            VertexLoad::from(metrics),
            VertexLoad {
                busy_ratio: Some(0.93),
                backpressured_ratio: Some(0.0),
                records_in_per_sec: None,
                records_out_per_sec: Some(1500.0),
            }
        );
    }

    #[test]
    fn parses_exception_history_including_global_failures() {
        let body = r#"{"exceptionHistory":{"truncated":false,"entries":[
            {"exceptionName":"java.util.concurrent.TimeoutException",
             "stacktrace":"java.util.concurrent.TimeoutException: Heartbeat timed out.\n\tat Foo.bar(Foo.java:1)",
             "timestamp":20,"failureLabels":{"type":"system"},"taskName":"Source (1/1)",
             "endpoint":"tm:1","taskManagerId":"tm-1",
             "concurrentExceptions":[{"exceptionName":"E","stacktrace":"","timestamp":20,
                                      "taskName":"Sink (1/1)","endpoint":null}]},
            {"exceptionName":"org.apache.flink.util.FlinkException","stacktrace":"",
             "timestamp":10,"taskName":null,"endpoint":null,"taskManagerId":null}]}}"#;

        let history = serde_json::from_str::<Exceptions>(body).unwrap().history;

        let [task, global] = &history.entries[..] else {
            panic!("expected two entries");
        };
        assert_eq!(
            task.summary(),
            "java.util.concurrent.TimeoutException: Heartbeat timed out."
        );
        assert_eq!(task.failure_labels["type"], "system");
        assert_eq!(
            task.concurrent_exceptions[0].task_name.as_deref(),
            Some("Sink (1/1)")
        );
        assert_eq!(global.task_name, None);
        assert_eq!(global.summary(), "org.apache.flink.util.FlinkException");
    }

    #[test]
    fn parses_taskmanagers_and_their_string_metrics() {
        let body = r#"{"taskmanagers":[{"id":"tm:1","path":"pekko.tcp://flink@tm:1/user/rpc/taskmanager_0",
            "dataPort":43389,"timeSinceLastHeartbeat":1796799211941,"slotsNumber":48,"freeSlots":2,
            "hardware":{"cpuCores":32,"physicalMemory":132068651008,"freeMemory":5234491392},
            "memoryConfiguration":{"taskHeap":5100273552,"totalProcessMemory":17179869184}}]}"#;
        let metrics = r#"[{"id":"Status.JVM.CPU.Load","value":"0.0159"},
            {"id":"Status.JVM.Memory.Heap.Used","value":"2687159808"}]"#;

        let tm = &serde_json::from_str::<TaskManagers>(body)
            .unwrap()
            .taskmanagers[0];
        let load = JvmLoad::from(serde_json::from_str::<Vec<Metric>>(metrics).unwrap());

        assert_eq!(tm.last_heartbeat, 1796799211941);
        assert_eq!(tm.slots_number - tm.free_slots, 46);
        assert_eq!(tm.hardware.free_memory, 5234491392);
        assert_eq!(tm.memory_configuration.total_process_memory, 17179869184);
        assert_eq!(load.cpu_load, Some(0.0159));
        assert_eq!(load.heap_used, Some(2687159808));
        assert_eq!(load.managed_used, None);
        let unmeasured = [Metric {
            id: "Status.JVM.CPU.Load".to_owned(),
            value: "-1.0".to_owned(),
        }];
        assert_eq!(JvmLoad::from(Vec::from(unmeasured)).cpu_load, None);
    }
}
