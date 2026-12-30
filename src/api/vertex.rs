use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Deserializer};

use super::{
    AttemptCache, CheckpointSubtasks, Client, EarlierAttempts, Metric, OpenCheckpoint, VertexTotals,
};
use super::{FlameGraph, FlameMode, MetricChoice, VertexMetrics};

/// Tabs of the panel under the vertex table, in the order `[` and `]` walk them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VertexTab {
    Detail,
    SubTasks,
    /// Earlier attempts of the subtasks.
    Attempts,
    TaskManagers,
    BackPressure,
    Watermarks,
    Accumulators,
    Timeline,
    Metrics,
    FlameGraph,
}

impl VertexTab {
    pub const ALL: [Self; 10] = [
        Self::Detail,
        Self::SubTasks,
        Self::Attempts,
        Self::TaskManagers,
        Self::BackPressure,
        Self::Watermarks,
        Self::Accumulators,
        Self::Timeline,
        Self::Metrics,
        Self::FlameGraph,
    ];

    pub fn title(self) -> &'static str {
        match self {
            Self::Detail => "Detail",
            Self::SubTasks => "SubTasks",
            Self::Attempts => "Attempts",
            Self::TaskManagers => "TaskManagers",
            Self::BackPressure => "BackPressure",
            Self::Watermarks => "Watermarks",
            Self::Accumulators => "Accumulators",
            Self::Timeline => "Timeline",
            Self::Metrics => "Metrics",
            Self::FlameGraph => "FlameGraph",
        }
    }

    pub fn step(self, forward: bool) -> Self {
        let count = Self::ALL.len();
        let index = Self::ALL.iter().position(|tab| *tab == self).unwrap_or(0);
        let offset = if forward { 1 } else { count - 1 };
        Self::ALL[(index + offset) % count]
    }
}

/// What a panel shows about a vertex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PanelTab {
    Vertex(VertexTab),
    Metrics(MetricChoice),
    FlameGraph(FlameMode),
    /// The vertex's subtasks in the checkpoint with this id.
    Checkpoint(u64),
}

/// The vertex and tab whose data the poller loads for the panel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanelWatch {
    pub vertex_id: String,
    pub tab: PanelTab,
    /// Where the values start in a tab that loads them for the rows in sight only.
    pub first_row: usize,
}

pub struct LoadedPanel {
    pub watch: PanelWatch,
    pub data: Result<PanelData, String>,
}

pub enum PanelData {
    SubTasks(Vec<Subtask>),
    Attempts(EarlierAttempts),
    TaskManagers(Vec<VertexTaskManager>),
    BackPressure(BackPressure),
    Watermarks(Vec<SubtaskWatermark>),
    Accumulators(Accumulators),
    Timeline(SubtaskTimes),
    Checkpoint(Arc<CheckpointSubtasks>),
    Metrics(VertexMetrics),
    FlameGraph(FlameGraph),
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct Subtask {
    pub subtask: u32,
    pub status: String,
    pub attempt: u32,
    pub endpoint: String,
    pub start_time: i64,
    pub duration: i64,
    pub metrics: VertexTotals,
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub struct VertexSubtasks {
    pub subtasks: Vec<Subtask>,
}

/// A vertex's subtasks on one TaskManager, summed.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct VertexTaskManager {
    pub endpoint: String,
    pub taskmanager_id: String,
    pub status: String,
    pub duration: i64,
    pub metrics: VertexTotals,
    /// Subtask count per state, keyed by upper-case state name.
    pub status_counts: BTreeMap<String, u32>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct VertexTaskManagers {
    taskmanagers: Vec<VertexTaskManager>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct BackPressure {
    /// "deprecated" when Flink has no sample for the vertex; it then leaves the other
    /// fields out, as in the test below.
    pub status: String,
    #[serde(rename = "backpressureLevel")]
    pub level: String,
    pub subtasks: Vec<SubtaskBackPressure>,
}

impl BackPressure {
    pub fn is_sampled(&self) -> bool {
        self.status == "ok"
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SubtaskBackPressure {
    pub subtask: u32,
    #[serde(rename = "backpressureLevel")]
    pub level: String,
    #[serde(deserialize_with = "ratio")]
    pub ratio: Option<f64>,
    #[serde(rename = "idleRatio", deserialize_with = "ratio")]
    pub idle_ratio: Option<f64>,
    #[serde(rename = "busyRatio", deserialize_with = "ratio")]
    pub busy_ratio: Option<f64>,
}

/// Flink writes a number it cannot measure as the string "NaN", as the checkpoint
/// percentiles in `Aggregate` show; a ratio that is not a finite number becomes `None`.
fn ratio<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<f64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Number(f64),
        Text(String),
    }
    Ok(match Raw::deserialize(deserializer)? {
        Raw::Number(number) => Some(number),
        Raw::Text(text) => text.parse().ok().filter(|number: &f64| number.is_finite()),
    })
}

#[derive(Debug, PartialEq)]
pub struct SubtaskWatermark {
    pub subtask: u32,
    /// Epoch millis; `None` until the subtask has received a watermark.
    pub watermark: Option<i64>,
}

/// Flink reports `Long.MIN_VALUE` for a subtask that has not received a watermark.
fn watermarks(metrics: Vec<Metric>) -> Vec<SubtaskWatermark> {
    let mut watermarks: Vec<SubtaskWatermark> = metrics
        .iter()
        .filter_map(|metric| {
            let subtask = metric.id.strip_suffix(".currentInputWatermark")?;
            Some(SubtaskWatermark {
                subtask: subtask.parse().ok()?,
                watermark: metric.value.parse().ok().filter(|ms| *ms != i64::MIN),
            })
        })
        .collect();
    watermarks.sort_by_key(|w| w.subtask);
    watermarks
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Accumulator {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub value: String,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
struct VertexAccumulators {
    user_accumulators: Vec<Accumulator>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct SubtaskAccumulators {
    pub subtask: u32,
    pub user_accumulators: Vec<Accumulator>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct AllSubtaskAccumulators {
    subtasks: Vec<SubtaskAccumulators>,
}

pub struct Accumulators {
    /// Merged over the vertex's subtasks.
    pub vertex: Vec<Accumulator>,
    pub subtasks: Vec<SubtaskAccumulators>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SubtaskTimes {
    /// The JobManager's clock when it answered, epoch millis.
    pub now: i64,
    pub subtasks: Vec<SubtaskTime>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct SubtaskTime {
    pub subtask: u32,
    pub endpoint: String,
    pub duration: i64,
    /// When the subtask entered each state, keyed by upper-case state name; 0 for a
    /// state it has not entered.
    pub timestamps: BTreeMap<String, i64>,
}

/// Seen on 2.3.1 for a failed vertex whose subtasks never ran.
fn explain_no_sample(error: anyhow::Error) -> anyhow::Error {
    match error.downcast_ref::<ureq::Error>() {
        Some(ureq::Error::StatusCode(500)) => anyhow::anyhow!(
            "Flink answered HTTP 500, as it does for a vertex whose subtasks never ran"
        ),
        _ => error,
    }
}

impl Client {
    /// `None` for the Detail tab, which the job detail already covers.
    pub(super) fn vertex_panel(
        &self,
        jid: &str,
        watch: &PanelWatch,
        open_checkpoint: &mut OpenCheckpoint,
        attempts: &mut AttemptCache,
    ) -> Option<anyhow::Result<PanelData>> {
        let vertex = format!("/jobs/{jid}/vertices/{}", watch.vertex_id);
        let tab = match &watch.tab {
            PanelTab::Vertex(tab) => tab,
            PanelTab::Metrics(choice) => {
                let metrics = self.vertex_metrics(&vertex, choice, watch.first_row);
                return Some(metrics.map(PanelData::Metrics));
            }
            PanelTab::FlameGraph(mode) => {
                let graph = self.flame_graph(&vertex, *mode);
                return Some(graph.map(PanelData::FlameGraph));
            }
            PanelTab::Checkpoint(id) => {
                let subtasks =
                    self.checkpoint_subtasks(jid, *id, &watch.vertex_id, open_checkpoint);
                return Some(subtasks.map(PanelData::Checkpoint));
            }
        };
        Some(match tab {
            // The last two carry a filter or mode, so they are `PanelTab`s of their own.
            VertexTab::Detail | VertexTab::Metrics | VertexTab::FlameGraph => return None,
            VertexTab::SubTasks => self
                .get::<VertexSubtasks>(&vertex)
                .map(|v| PanelData::SubTasks(v.subtasks)),
            VertexTab::Attempts => self
                .earlier_attempts(&vertex, attempts)
                .map(PanelData::Attempts),
            VertexTab::TaskManagers => self
                .get::<VertexTaskManagers>(&format!("{vertex}/taskmanagers"))
                .map(|v| PanelData::TaskManagers(v.taskmanagers)),
            VertexTab::BackPressure => self
                .get(&format!("{vertex}/backpressure"))
                .map_err(explain_no_sample)
                .map(PanelData::BackPressure),
            VertexTab::Watermarks => self
                .get(&format!("{vertex}/watermarks"))
                .map(|metrics| PanelData::Watermarks(watermarks(metrics))),
            VertexTab::Accumulators => self.accumulators(&vertex).map(PanelData::Accumulators),
            VertexTab::Timeline => self
                .get(&format!("{vertex}/subtasktimes"))
                .map(PanelData::Timeline),
        })
    }

    fn accumulators(&self, vertex: &str) -> anyhow::Result<Accumulators> {
        Ok(Accumulators {
            vertex: self
                .get::<VertexAccumulators>(&format!("{vertex}/accumulators"))?
                .user_accumulators,
            subtasks: self
                .get::<AllSubtaskAccumulators>(&format!("{vertex}/subtasks/accumulators"))?
                .subtasks,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_through_tabs_and_wraps() {
        assert_eq!(VertexTab::Detail.step(true), VertexTab::SubTasks);
        assert_eq!(VertexTab::Detail.step(false), VertexTab::FlameGraph);
        assert_eq!(VertexTab::FlameGraph.step(true), VertexTab::Detail);
    }

    #[test]
    fn parses_subtasks_and_taskmanagers_of_a_vertex() {
        let subtasks = r#"{"id":"v","now":1,"subtasks":[{"subtask":1,"status":"RUNNING","attempt":2,
            "endpoint":"tm:46475","start-time":5,"end-time":-1,"duration":8079,
            "metrics":{"read-bytes":0,"write-bytes":131852,"write-records":8020,"accumulated-busy-time":275.0},
            "taskmanager-id":"tm-1","status-duration":{"RUNNING":8042}}]}"#;
        let taskmanagers = r#"{"id":"v","taskmanagers":[{"endpoint":"tm:46475","status":"RUNNING",
            "duration":8112,"metrics":{"write-records":16040},
            "status-counts":{"CREATED":0,"RUNNING":2},"taskmanager-id":"tm-1","aggregated":{}}]}"#;

        let subtask = &serde_json::from_str::<VertexSubtasks>(subtasks)
            .unwrap()
            .subtasks[0];
        let tm = &serde_json::from_str::<VertexTaskManagers>(taskmanagers)
            .unwrap()
            .taskmanagers[0];

        assert_eq!((subtask.subtask, subtask.attempt), (1, 2));
        assert_eq!(subtask.endpoint, "tm:46475");
        assert_eq!(subtask.metrics.write_records, 8020);
        assert_eq!(tm.taskmanager_id, "tm-1");
        assert_eq!(tm.status_counts["RUNNING"], 2);
        assert_eq!(tm.metrics.write_records, 16040);
    }

    #[test]
    fn parses_back_pressure_with_both_level_spellings_nan_and_no_sample() {
        let sampled = r#"{"status":"ok","backpressureLevel":"high","end-timestamp":1,
            "subtasks":[{"subtask":0,"backpressureLevel":"high","ratio":0.9,"idleRatio":0.1,
                         "busyRatio":"NaN","backpressure-level":"high"}],
            "backpressure-level":"high"}"#;

        let back_pressure: BackPressure = serde_json::from_str(sampled).unwrap();
        let unsampled: BackPressure = serde_json::from_str(r#"{"status":"deprecated"}"#).unwrap();

        assert!(back_pressure.is_sampled());
        assert_eq!(back_pressure.level, "high");
        let subtask = &back_pressure.subtasks[0];
        assert_eq!(subtask.ratio, Some(0.9));
        assert_eq!(subtask.idle_ratio, Some(0.1));
        assert_eq!(subtask.busy_ratio, None);
        assert!(!unsampled.is_sampled());
        assert!(unsampled.subtasks.is_empty());
    }

    #[test]
    fn reads_watermarks_per_subtask_in_order() {
        let body = r#"[{"id":"10.currentInputWatermark","value":"1796859346652"},
            {"id":"2.currentInputWatermark","value":"-9223372036854775808"},
            {"id":"unrelated","value":"1"}]"#;

        let watermarks = watermarks(serde_json::from_str(body).unwrap());

        let expected = [(2, None), (10, Some(1796859346652))]
            .map(|(subtask, watermark)| SubtaskWatermark { subtask, watermark });
        assert_eq!(watermarks, expected);
    }

    #[test]
    fn parses_accumulators_and_subtask_times() {
        let accumulators = r#"{"id":"v","parallelism":1,"subtasks":[{"subtask":3,"attempt":0,
            "endpoint":"tm:1","user-accumulators":[{"name":"lines","type":"LongCounter","value":"42"}]}]}"#;
        let times = r#"{"id":"v","now":90,"subtasks":[{"subtask":0,"endpoint":"(unassigned)",
            "duration":47,"timestamps":{"CREATED":10,"SCHEDULED":12,"RUNNING":0}}]}"#;

        let subtasks = serde_json::from_str::<AllSubtaskAccumulators>(accumulators)
            .unwrap()
            .subtasks;
        let times: SubtaskTimes = serde_json::from_str(times).unwrap();

        let accumulator = &subtasks[0].user_accumulators[0];
        assert_eq!(subtasks[0].subtask, 3);
        assert_eq!(
            (accumulator.name.as_str(), accumulator.kind.as_str()),
            ("lines", "LongCounter")
        );
        assert_eq!(accumulator.value, "42");
        assert_eq!(times.now, 90);
        assert_eq!(times.subtasks[0].timestamps["SCHEDULED"], 12);
    }
}
