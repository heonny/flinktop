mod attempts;
mod checkpoint;
mod evidence;
mod flamegraph;
mod job;
mod metrics;
mod nodes;
mod vertex;

pub use attempts::{AttemptCache, EarlierAttempts};
pub use checkpoint::{CheckpointOperator, CheckpointSubtask, CheckpointSubtasks, OpenCheckpoint};
pub use flamegraph::{FlameGraph, FlameMode, Frame};
pub use job::{ExecutionConfig, JobPage, ResourceRequirements, Skew, VertexSkew};
pub use metrics::{MetricChoice, VertexMetric, VertexMetrics};
use nodes::encode_segment;
pub use nodes::{
    Environment, Jar, LogFile, Node, NodeContent, NodeMetrics, NodeTab, NodeText, Profile,
    log_error, printable,
};
pub use vertex::{
    Accumulator, LoadedPanel, PanelData, PanelTab, PanelWatch, SubtaskTimes, SubtaskWatermark,
    VertexTab,
};

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};
use ureq::tls::TlsConfig;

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
    #[serde(rename = "job-type")]
    pub job_type: String,
    pub start_time: i64,
    pub duration: i64,
    /// The JobManager's clock when it answered.
    pub now: i64,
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
    /// Tells one hot subtask from a vertex whose subtasks are all busy.
    pub average_busy_ratio: Option<f64>,
    pub backpressured_ratio: Option<f64>,
    pub records_in_per_sec: Option<f64>,
    pub records_out_per_sec: Option<f64>,
}

const LOAD_METRICS_QUERY: &str = "get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond,\
numRecordsInPerSecond,numRecordsOutPerSecond&agg=max,avg,sum";

#[derive(Deserialize)]
struct AggregatedMetric {
    id: String,
    #[serde(default, deserialize_with = "measured")]
    max: Option<f64>,
    #[serde(default, deserialize_with = "measured")]
    avg: Option<f64>,
    #[serde(default, deserialize_with = "measured")]
    sum: Option<f64>,
}

/// Flink sends the string "NaN" where it cannot measure, as for the busy time of some
/// sources (seen for the SQL datagen source on 2.2.1).
fn measured<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<f64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Value {
        Number(f64),
        Text(String),
    }
    let number = match Option::<Value>::deserialize(deserializer)? {
        Some(Value::Number(number)) => Some(number),
        Some(Value::Text(text)) => text.parse().ok(),
        None => None,
    };
    Ok(number.filter(|n: &f64| n.is_finite()))
}

impl From<Vec<AggregatedMetric>> for VertexLoad {
    fn from(metrics: Vec<AggregatedMetric>) -> Self {
        let find = |id: &str| metrics.iter().find(|m| m.id == id);
        let ms_per_sec_to_ratio = |ms: f64| ms / 1000.0;
        Self {
            busy_ratio: find("busyTimeMsPerSecond")
                .and_then(|m| m.max)
                .map(ms_per_sec_to_ratio),
            average_busy_ratio: find("busyTimeMsPerSecond")
                .and_then(|m| m.avg)
                .map(ms_per_sec_to_ratio),
            backpressured_ratio: find("backPressuredTimeMsPerSecond")
                .and_then(|m| m.max)
                .map(ms_per_sec_to_ratio),
            records_in_per_sec: find("numRecordsInPerSecond").and_then(|m| m.sum),
            records_out_per_sec: find("numRecordsOutPerSecond").and_then(|m| m.sum),
        }
    }
}

#[derive(Default)]
pub struct Checkpoints {
    pub config: CheckpointConfig,
    pub stats: CheckpointStats,
}

impl Checkpoints {
    /// Flink still answers both endpoints for a job without checkpointing; it reports
    /// `Long.MAX_VALUE` as the interval (observed on 2.0.0).
    pub fn is_enabled(&self) -> bool {
        self.config.has_interval() || self.stats.counts.total > 0
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointConfig {
    pub mode: String,
    pub interval: i64,
    pub timeout: i64,
    pub min_pause: i64,
    pub max_concurrent: i64,
    pub unaligned_checkpoints: bool,
    pub tolerable_failed_checkpoints: i64,
    pub state_backend: String,
    pub checkpoint_storage: String,
    pub aligned_checkpoint_timeout: i64,
    pub checkpoints_after_tasks_finish: bool,
    pub externalization: Externalization,
    pub state_changelog_enabled: bool,
    pub changelog_periodic_materialization_interval: i64,
    pub changelog_storage: String,
}

/// Whether checkpoints outlive the job.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Externalization {
    pub enabled: bool,
    pub delete_on_cancellation: bool,
}

impl CheckpointConfig {
    /// Without one the job takes no checkpoints, and the other values mean nothing.
    pub fn has_interval(&self) -> bool {
        self.interval > 0 && self.interval != i64::MAX
    }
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
    pub state_size: i64,
    pub processed_data: i64,
    pub persisted_data: i64,
    pub num_subtasks: u32,
    pub num_acknowledged_subtasks: u32,
    /// By vertex id. Empty in the history; only the details of one checkpoint have them.
    pub tasks: BTreeMap<String, CheckpointOperator>,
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
    pub metaspace_used: Option<i64>,
    pub metaspace_max: Option<i64>,
    /// Share of the time spent in garbage collection.
    pub gc_ratio: Option<f64>,
}

const JVM_METRICS_QUERY: &str = "get=Status.JVM.CPU.Load,Status.JVM.Memory.Heap.Used,\
Status.JVM.Memory.Heap.Max,Status.Flink.Memory.Managed.Used,\
Status.JVM.Memory.Metaspace.Used,Status.JVM.Memory.Metaspace.Max,\
Status.JVM.GarbageCollector.All.TimeMsPerSecond";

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
            metaspace_used: bytes("Status.JVM.Memory.Metaspace.Used"),
            metaspace_max: bytes("Status.JVM.Memory.Metaspace.Max"),
            gc_ratio: find("Status.JVM.GarbageCollector.All.TimeMsPerSecond")
                .and_then(|v| v.parse::<f64>().ok())
                .filter(|ms| ms.is_finite())
                .map(|ms| ms / 1000.0),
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
    pub task_manager_id: Option<String>,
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
    /// One checkpoint, opened from the Checkpoints section by its id.
    CheckpointDetail(u64),
    Exceptions,
    Diagnosis,
    /// With Accumulators, Graph and Skew, the pages of the Job section.
    Configuration,
    Accumulators,
    /// The third page, drawn from the job detail alone.
    Graph,
    Skew,
}

/// What the poller loads beyond the cluster and job overviews: the data of the open view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Focus {
    /// Nothing beyond the overviews.
    Overview,
    Cluster,
    /// The job's open section and, under the vertex or operator table, the panel that
    /// needs data of its own.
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
    /// Loaded with a job or the Cluster view, for the current values next to advice.
    pub config: Option<Arc<ClusterConfig>>,
}

#[derive(Default)]
pub struct ClusterConfig {
    /// What the JobManager was started with; options left at their default are missing.
    /// `None` when it could not be read.
    pub options: Option<BTreeMap<String, String>>,
    /// Offset of the cluster's time zone from UTC in milliseconds.
    pub utc_offset: Option<i64>,
    /// Without load. Their memory layout is what Flink made of the options. Empty when
    /// they could not be read.
    pub taskmanagers: Vec<TaskManager>,
}

impl ClusterConfig {
    fn uses_adaptive_scheduler(&self) -> bool {
        let is = |option: &str, value: &str| {
            let options = self.options.as_ref();
            let set = options.and_then(|options| options.get(option));
            set.is_some_and(|set| set.eq_ignore_ascii_case(value))
        };
        is("jobmanager.scheduler", "adaptive") || is("scheduler-mode", "reactive")
    }
}

#[cfg(test)]
impl ClusterConfig {
    pub fn new<'a>(options: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        Self {
            options: Some(
                options
                    .into_iter()
                    .map(|(key, value)| (key.to_owned(), value.to_owned()))
                    .collect(),
            ),
            taskmanagers: Vec::new(),
            utc_offset: None,
        }
    }
}

/// What Flink tells the Web Dashboard about itself.
#[derive(Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
struct DashboardConfig {
    timezone_offset: Option<i64>,
}

fn set_options(entries: Vec<ConfigEntry>) -> BTreeMap<String, String> {
    let set = |e: ConfigEntry| Some((e.key, e.value?));
    entries.into_iter().filter_map(set).collect()
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ConfigEntry {
    key: String,
    value: Option<String>,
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
    /// Under the vertex or operator table, when it needs data of its own.
    pub panel: Option<LoadedPanel>,
    /// Loaded in every section while the job runs, for the diagnosis.
    pub checkpoints: Option<CheckpointsResult>,
    /// The one open in detail.
    pub checkpoint: Option<Result<Arc<CheckpointEntry>, String>>,
    /// The open page of the Job section.
    pub page: Option<Result<JobPage, String>>,
    /// Loaded in every section while the job runs or after it failed.
    pub exceptions: Option<ExceptionsResult>,
}

pub type CheckpointsResult = Result<Arc<Checkpoints>, String>;
pub type ExceptionsResult = Result<Arc<Exceptions>, String>;

/// What only the diagnosis and its advice need can be slightly old, so most refreshes
/// reuse it instead of asking Flink. A section that shows such data itself loads it anew.
#[derive(Default)]
pub struct JobCache {
    checkpoints: Cached<Checkpoints>,
    exceptions: Cached<Exceptions>,
    config: Cached<ClusterConfig>,
    open_checkpoint: OpenCheckpoint,
    attempts: AttemptCache,
}

impl JobCache {
    pub fn clear(&mut self) {
        // The open checkpoint stays: Flink may no longer be able to answer for it, and
        // what can still change is read anew anyway.
        *self = Self {
            open_checkpoint: std::mem::take(&mut self.open_checkpoint),
            // Attempts that have ended never change.
            attempts: std::mem::take(&mut self.attempts),
            ..Self::default()
        };
    }
}

struct Cached<T>(Option<CacheEntry<T>>);

struct CacheEntry<T> {
    key: String,
    fetched_at: Instant,
    /// Errors are kept too: an endpoint that times out would otherwise stall every refresh.
    result: Result<Arc<T>, String>,
}

const JOB_CACHE_TTL: Duration = Duration::from_secs(15);

impl<T> Default for Cached<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T> Cached<T> {
    fn get(&self, key: &str, now: Instant) -> Option<Result<Arc<T>, String>> {
        self.0
            .as_ref()
            .filter(|c| c.key == key)
            .filter(|c| now.duration_since(c.fetched_at) < JOB_CACHE_TTL)
            .map(|c| c.result.clone())
    }

    fn store(&mut self, key: &str, now: Instant, result: Result<Arc<T>, String>) {
        self.0 = Some(CacheEntry {
            key: key.to_owned(),
            fetched_at: now,
            result,
        });
    }

    /// `must_be_fresh` for the section that shows the data itself.
    fn get_or_fetch(
        &mut self,
        key: &str,
        must_be_fresh: bool,
        fetch: impl FnOnce() -> anyhow::Result<T>,
    ) -> Result<Arc<T>, String> {
        if !must_be_fresh && let Some(result) = self.get(key, Instant::now()) {
            return result;
        }
        let result = fetch().map(Arc::new).map_err(|e| format!("{e:#}"));
        self.store(key, Instant::now(), result.clone());
        result
    }
}

/// One request after the other, 100 jobs took over a minute at a 30 ms round trip.
const AT_ONCE: usize = 8;

/// Works on several items at the same time and takes no more once `work` returns false.
pub fn at_once<T>(items: impl Iterator<Item = T> + Send, work: impl Fn(T) -> bool + Sync) {
    let items = Mutex::new(items);
    let goes_on = AtomicBool::new(true);
    let next = || items.lock().ok()?.next();
    thread::scope(|scope| {
        for _ in 0..AT_ONCE {
            scope.spawn(|| {
                while goes_on.load(Relaxed)
                    && let Some(item) = next()
                {
                    if !work(item) {
                        goes_on.store(false, Relaxed);
                    }
                }
            });
        }
    });
}

#[derive(Clone)]
pub struct Client {
    agent: ureq::Agent,
    base_url: String,
}

impl Client {
    pub fn new(base_url: &str, timeout: Duration, tls: TlsConfig) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            .tls_config(tls)
            .max_idle_connections_per_host(AT_ONCE)
            // Otherwise a redirect could lead on without encryption.
            .https_only(base_url.to_ascii_lowercase().starts_with("https://"))
            .build()
            .into();
        Self {
            agent,
            base_url: base_url.trim_end_matches('/').to_owned(),
        }
    }

    pub fn snapshot(&self, focus: &Focus, cache: &mut JobCache) -> anyhow::Result<Snapshot> {
        let cluster = self.get("/overview").map_err(explain_certificate)?;
        let mut jobs = self.get::<JobsOverview>("/jobs/overview")?.jobs;
        sort_jobs(&mut jobs);
        let watched = match focus {
            Focus::Job(watch, panel) => Some(self.watched_job(watch, panel.as_ref(), cache)),
            _ => None,
        };
        let nodes = (focus == &Focus::Cluster).then(|| self.nodes());
        let config = (focus != &Focus::Overview)
            .then(|| {
                cache
                    .config
                    .get_or_fetch("", false, || Ok(self.cluster_config()))
            })
            .and_then(Result::ok);
        Ok(Snapshot {
            cluster,
            jobs,
            watched,
            nodes,
            config,
        })
    }

    pub fn nodes(&self) -> Result<ClusterNodes, String> {
        self.taskmanagers()
            .map(|taskmanagers| ClusterNodes {
                jobmanager: self
                    .get::<Vec<Metric>>(&format!("/jobmanager/metrics?{JVM_METRICS_QUERY}"))
                    .ok()
                    .map(JvmLoad::from),
                taskmanagers,
            })
            .map_err(|e| format!("{e:#}"))
    }

    /// Each part is read on its own, so that one failing endpoint does not hide the other.
    pub fn cluster_config(&self) -> ClusterConfig {
        let options = self.get::<Vec<ConfigEntry>>("/jobmanager/config").ok();
        let taskmanagers = self.get::<TaskManagers>("/taskmanagers");
        ClusterConfig {
            options: options.map(set_options),
            taskmanagers: taskmanagers.map(|t| t.taskmanagers).unwrap_or_default(),
            utc_offset: self
                .get::<DashboardConfig>("/config")
                .ok()
                .and_then(|config| config.timezone_offset),
        }
    }

    fn taskmanagers(&self) -> anyhow::Result<Vec<TaskManager>> {
        let mut taskmanagers = self.get::<TaskManagers>("/taskmanagers")?.taskmanagers;
        taskmanagers.sort_by(|a, b| a.id.cmp(&b.id));
        at_once(taskmanagers.iter_mut(), |tm| {
            let path = format!("/taskmanagers/{}/metrics?{JVM_METRICS_QUERY}", tm.id);
            match self.get::<Vec<Metric>>(&path) {
                Ok(metrics) => tm.load = Some(JvmLoad::from(metrics)),
                Err(e) if is_bad_response(&e) => {}
                // A transport failure would repeat for every TaskManager, one timeout
                // each, so stop and show the list already fetched without the rest.
                Err(_) => return false,
            }
            true
        });
        Ok(taskmanagers)
    }

    fn watched_job(
        &self,
        watch: &Watch,
        panel: Option<&PanelWatch>,
        cache: &mut JobCache,
    ) -> WatchedJob {
        let to_message = |e: anyhow::Error| format!("{e:#}");
        let jid = &watch.jid;
        // Section data is fetched only after the detail succeeded: during an outage it
        // would add one more timeout before the screen can show the error.
        let loaded = self.job_detail(watch).map(|detail| {
            // A job that changes state has new exceptions, so older data must not explain it.
            let key = format!("{jid} {}", detail.state);
            let is_open = |section| watch.section == section;
            // A failed job's checkpoint settings are the current values its advice shows.
            let is_diagnosed = is_diagnosed_state(&detail.state);
            let checkpoints = (is_diagnosed || is_open(JobSection::Checkpoints)).then(|| {
                let fresh = is_open(JobSection::Checkpoints);
                let fetch = || self.checkpoints(jid);
                cache.checkpoints.get_or_fetch(&key, fresh, fetch)
            });
            let exceptions = (is_diagnosed || is_open(JobSection::Exceptions)).then(|| {
                let fresh = is_open(JobSection::Exceptions);
                let fetch = || self.get(&format!("/jobs/{jid}/exceptions"));
                cache.exceptions.get_or_fetch(&key, fresh, fetch)
            });
            let open_checkpoint = &mut cache.open_checkpoint;
            let checkpoint = match watch.section {
                JobSection::CheckpointDetail(id) => Some(
                    self.checkpoint_details(jid, id, open_checkpoint)
                        .map_err(to_message),
                ),
                _ => None,
            };
            let panel = panel.and_then(|panel| {
                let data = self
                    .vertex_panel(jid, panel, open_checkpoint, &mut cache.attempts)?
                    .map_err(to_message);
                Some(LoadedPanel {
                    watch: panel.clone(),
                    data,
                })
            });
            // Flink logs an error for every such request to another scheduler.
            let has_requirements = is_open(JobSection::Configuration)
                && !is_terminal_state(&detail.state)
                && detail.job_type == "STREAMING"
                && cache
                    .config
                    .get_or_fetch("", false, || Ok(self.cluster_config()))
                    .is_ok_and(|config| config.uses_adaptive_scheduler());
            let page = self
                .job_page(&detail, watch.section, has_requirements)
                .map(|page| page.map_err(to_message));
            LoadedJob {
                detail,
                page,
                panel,
                checkpoints,
                checkpoint,
                exceptions,
            }
        });
        WatchedJob {
            watch: watch.clone(),
            loaded: loaded.map_err(to_message),
        }
    }

    /// Everything the diagnosis of one job reads.
    pub fn scan_job(&self, jid: &str) -> Result<LoadedJob, String> {
        let watch = Watch {
            jid: jid.to_owned(),
            section: JobSection::Diagnosis,
        };
        self.watched_job(&watch, None, &mut JobCache::default())
            .loaded
    }

    /// Defaults, which count as disabled, for a job without a checkpoint coordinator such
    /// as a batch job: Flink answers 404 with "Checkpointing is not enabled for this job"
    /// (seen on 2.2.1).
    fn checkpoints(&self, jid: &str) -> anyhow::Result<Checkpoints> {
        match self.reported_checkpoints(jid) {
            Err(e) if is_not_found(&e) => Ok(Checkpoints::default()),
            other => other,
        }
    }

    fn reported_checkpoints(&self, jid: &str) -> anyhow::Result<Checkpoints> {
        Ok(Checkpoints {
            config: self.get(&format!("/jobs/{jid}/checkpoints/config"))?,
            stats: self.get(&format!("/jobs/{jid}/checkpoints"))?,
        })
    }

    /// With the load of each vertex, which the diagnosis reads in every section while
    /// the job runs.
    fn job_detail(&self, watch: &Watch) -> anyhow::Result<JobDetail> {
        let jid = &watch.jid;
        let mut detail: JobDetail = self.get(&format!("/jobs/{jid}"))?;
        if watch.section != JobSection::Vertices && is_terminal_state(&detail.state) {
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
                // The other sections do not show the load; without it the diagnosis says
                // it cannot judge these vertices.
                Err(_) if watch.section != JobSection::Vertices => break,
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
            .with_context(|| format!("GET {}", without_credentials(&url)))
    }
}

/// For the screen, which others may see: `http://user:password@host` without the user.
pub fn without_credentials(url: &str) -> String {
    // An address without one does not work, but still ends up in the error that says so.
    let scheme_end = url.find("://").map_or(0, |at| at + 3);
    let (scheme, rest) = url.split_at(scheme_end);
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, path) = rest.split_at(end);
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    format!("{scheme}{host}{path}")
}

/// Usually the cluster has a certificate of its own, which no public authority signed.
fn explain_certificate(error: anyhow::Error) -> anyhow::Error {
    if format!("{error:#}").contains("UnknownIssuer") {
        error.context(
            "The certificate is not signed by a trusted authority; --ca-cert sets which to trust",
        )
    } else {
        error
    }
}

fn is_not_found(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<ureq::Error>(),
        Some(ureq::Error::StatusCode(404))
    )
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

/// Whether the diagnosis has something to say: about a job that is not over, or about why
/// it failed.
pub fn is_diagnosed_state(state: &str) -> bool {
    !is_terminal_state(state) || state == "FAILED"
}

fn sort_jobs(jobs: &mut [Job]) {
    jobs.sort_by_key(|job| (is_terminal_state(&job.state), Reverse(job.start_time)));
}

#[cfg(test)]
pub(crate) mod tests {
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

        assert!(!Checkpoints::default().is_enabled());
        assert!(!checkpoints(i64::MAX, 0).is_enabled());
        assert!(checkpoints(5_000, 0).is_enabled());
        assert!(checkpoints(i64::MAX, 3).is_enabled());
    }

    /// Answers each request with the body of its path, or 404 for any other path.
    pub(crate) fn serve(bodies: &'static [(&'static str, &'static str)]) -> Client {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
                let request = lines.next().unwrap().unwrap();
                while lines.next().is_some_and(|line| !line.unwrap().is_empty()) {}
                let path = request.split(' ').nth(1).unwrap();
                let body = bodies.iter().find(|(p, _)| *p == path).map(|(_, b)| *b);
                let status = if body.is_some() {
                    "200 OK"
                } else {
                    "404 Not Found"
                };
                let body = body.unwrap_or("{}");
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        Client::new(&url, Duration::from_secs(5), TlsConfig::default())
    }

    #[test]
    fn credentials_in_the_address_are_not_shown() {
        for (url, shown) in [
            ("http://me:p@ss@flink:8081/a@b", "http://flink:8081/a@b"),
            ("https://flink:8081", "https://flink:8081"),
            ("flink", "flink"),
            ("me:pass@flink:8081/a", "flink:8081/a"),
        ] {
            assert_eq!(without_credentials(url), shown);
        }
        let client = Client::new(
            "http://me:secret@127.0.0.1:1",
            Duration::from_secs(1),
            TlsConfig::default(),
        );
        let error = client.get::<JobDetail>("/jobs/1").unwrap_err();
        assert!(!format!("{error:#}").contains("secret"), "{error:#}");
    }

    #[test]
    fn an_https_address_is_never_asked_in_clear_text() {
        let get = |url: &str| {
            let tls = TlsConfig::default();
            let client = Client::new(url, Duration::from_secs(1), tls);
            // As a redirect would, this asks for a clear text address.
            let error = client.agent.get("http://127.0.0.1:1/").call().unwrap_err();
            error.to_string()
        };

        assert!(get("HTTPS://jobmanager:8081").contains("https"));
        assert!(!get("http://jobmanager:8081").contains("https"));
    }

    #[test]
    fn one_failing_endpoint_does_not_hide_the_other_half_of_the_config() {
        let without_options = serve(&[("/taskmanagers", r#"{"taskmanagers":[{"id":"a"}]}"#)]);
        let config = without_options.cluster_config();
        assert!(config.options.is_none());
        assert_eq!(config.taskmanagers.len(), 1);

        let without_taskmanagers = serve(&[(
            "/jobmanager/config",
            r#"[{"key":"a","value":"1"},{"key":"b","value":null}]"#,
        )]);
        let config = without_taskmanagers.cluster_config();
        assert_eq!(config.options.unwrap().len(), 1);
        assert!(config.taskmanagers.is_empty());
    }

    #[test]
    fn recognizes_the_adaptive_scheduler_but_not_the_batch_one() {
        let uses = |option, value| ClusterConfig::new([(option, value)]).uses_adaptive_scheduler();

        assert!(uses("jobmanager.scheduler", "Adaptive"));
        assert!(uses("scheduler-mode", "REACTIVE"));
        assert!(!uses("jobmanager.scheduler", "AdaptiveBatch"));
        assert!(!ClusterConfig::default().uses_adaptive_scheduler());
    }

    #[test]
    fn a_failed_job_still_loads_its_checkpoint_settings_and_exceptions() {
        let client = serve(&[
            ("/jobs/j", r#"{"jid":"j","state":"FAILED"}"#),
            (
                "/jobs/j/checkpoints/config",
                r#"{"interval":2000,"tolerable_failed_checkpoints":3}"#,
            ),
            ("/jobs/j/checkpoints", "{}"),
            ("/jobs/j/exceptions", "{}"),
        ]);
        let watch = Watch {
            jid: "j".into(),
            section: JobSection::Diagnosis,
        };

        let job = client.watched_job(&watch, None, &mut JobCache::default());

        let job = job.loaded.unwrap();
        let checkpoints = job.checkpoints.unwrap().unwrap();
        assert_eq!(checkpoints.config.tolerable_failed_checkpoints, 3);
        assert!(job.exceptions.unwrap().is_ok());
    }

    #[test]
    fn reuses_data_only_for_the_same_job_and_a_short_time() {
        let mut cache = Cached::<Checkpoints>::default();
        let stored = Instant::now();
        cache.store("a RUNNING", stored, Err("timed out".to_owned()));

        let soon = stored + Duration::from_secs(14);
        assert!(cache.get("a RUNNING", soon).is_some());
        assert!(cache.get("b RUNNING", soon).is_none());
        assert!(cache.get("a FAILED", soon).is_none());
        assert!(cache.get("a RUNNING", stored + JOB_CACHE_TTL).is_none());

        let fetched = |fresh, cache: &mut Cached<Checkpoints>| {
            cache
                .get_or_fetch("a RUNNING", fresh, || Ok(Checkpoints::default()))
                .is_ok()
        };
        assert!(!fetched(false, &mut cache), "the stored error");
        assert!(fetched(true, &mut cache));
        assert!(fetched(false, &mut cache));
    }

    #[test]
    fn converts_aggregated_metrics_into_load() {
        let body = r#"[{"id":"busyTimeMsPerSecond","max":930.0,"avg":400.0,"sum":1200.0},
            {"id":"backPressuredTimeMsPerSecond","max":0.0,"sum":0.0},
            {"id":"numRecordsOutPerSecond","max":500.0,"sum":1500.0}]"#;

        let metrics: Vec<AggregatedMetric> = serde_json::from_str(body).unwrap();

        assert_eq!(
            VertexLoad::from(metrics),
            VertexLoad {
                busy_ratio: Some(0.93),
                average_busy_ratio: Some(0.4),
                backpressured_ratio: Some(0.0),
                records_in_per_sec: None,
                records_out_per_sec: Some(1500.0),
            }
        );
    }

    #[test]
    fn keeps_backpressure_when_a_source_has_no_busy_time() {
        let body = r#"[{"id":"busyTimeMsPerSecond","max":"NaN","avg":"NaN","sum":"NaN"},
            {"id":"backPressuredTimeMsPerSecond","max":1000.0,"avg":1000.0,"sum":2000.0}]"#;

        let load = VertexLoad::from(serde_json::from_str::<Vec<AggregatedMetric>>(body).unwrap());

        assert_eq!(load.busy_ratio, None);
        assert_eq!(load.average_busy_ratio, None);
        assert_eq!(load.backpressured_ratio, Some(1.0));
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
            {"id":"Status.JVM.Memory.Heap.Used","value":"2687159808"},
            {"id":"Status.JVM.GarbageCollector.All.TimeMsPerSecond","value":"250.0"}]"#;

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
        assert_eq!(load.gc_ratio, Some(0.25));
        let unmeasured = [Metric {
            id: "Status.JVM.CPU.Load".to_owned(),
            value: "-1.0".to_owned(),
        }];
        assert_eq!(JvmLoad::from(Vec::from(unmeasured)).cpu_load, None);
    }
}
