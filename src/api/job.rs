//! What belongs to a job as a whole rather than to its vertices.

use std::collections::BTreeMap;

use serde::Deserialize;

use super::{Accumulator, Client, JobDetail, JobSection, is_bad_response, measured};

pub enum JobPage {
    Configuration(ExecutionConfig, Option<ResourceRequirements>),
    Accumulators(Vec<Accumulator>),
    /// By vertex id; without the vertices Flink has not measured yet.
    Skew(BTreeMap<String, VertexSkew>),
}

/// How unevenly a vertex's subtasks receive records.
#[derive(Debug, Default, PartialEq)]
pub struct VertexSkew {
    pub now: Skew,
    /// Since the vertex started.
    pub total: Skew,
}

#[derive(Debug, Default, PartialEq, Clone, Copy)]
pub struct Skew {
    /// How far the subtasks are from their average, from 0 to 100, as Flink computes it.
    pub percent: Option<f64>,
    pub busiest: Option<f64>,
    pub average: Option<f64>,
}

#[derive(Deserialize)]
struct SkewMetric {
    id: String,
    #[serde(default, deserialize_with = "measured")]
    skew: Option<f64>,
    #[serde(default, deserialize_with = "measured")]
    max: Option<f64>,
    #[serde(default, deserialize_with = "measured")]
    avg: Option<f64>,
}

impl From<Vec<SkewMetric>> for VertexSkew {
    fn from(metrics: Vec<SkewMetric>) -> Self {
        let of = |id: &str| {
            let metric = metrics.iter().find(|metric| metric.id == id);
            metric.map_or_else(Skew::default, |metric| Skew {
                percent: metric.skew,
                busiest: metric.max,
                average: metric.avg,
            })
        };
        Self {
            now: of("numRecordsInPerSecond"),
            total: of("numRecordsIn"),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
struct JobConfig {
    execution_config: ExecutionConfig,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
pub struct ExecutionConfig {
    pub restart_strategy: String,
    pub job_parallelism: i64,
    pub object_reuse_mode: bool,
    /// Global job parameters. Flink itself replaces the values of keys such as
    /// `db.password` by asterisks (seen on 2.2.1).
    pub user_config: BTreeMap<String, Option<String>>,
}

/// The parallelism the adaptive scheduler may choose from, by vertex id.
pub type ResourceRequirements = BTreeMap<String, VertexRequirement>;

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct VertexRequirement {
    pub parallelism: ParallelismBounds,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ParallelismBounds {
    pub lower_bound: i64,
    pub upper_bound: i64,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
struct JobAccumulators {
    user_task_accumulators: Vec<Accumulator>,
}

impl Client {
    fn skew(&self, detail: &JobDetail) -> anyhow::Result<BTreeMap<String, VertexSkew>> {
        let mut skew = BTreeMap::new();
        for vertex in &detail.vertices {
            let path = format!(
                "/jobs/{}/vertices/{}/subtasks/metrics\
                 ?get=numRecordsIn,numRecordsInPerSecond&agg=skew,max,avg",
                detail.jid, vertex.id
            );
            let metrics: Vec<SkewMetric> = match self.get(&path) {
                Ok(metrics) => metrics,
                // One vertex answered oddly must not hide the others; without a connection
                // each would wait for its own timeout.
                Err(e) if is_bad_response(&e) => continue,
                Err(e) => return Err(e),
            };
            if !metrics.is_empty() {
                skew.insert(vertex.id.clone(), VertexSkew::from(metrics));
            }
        }
        Ok(skew)
    }

    /// `None` for the sections that show something else.
    pub(super) fn job_page(
        &self,
        detail: &JobDetail,
        section: JobSection,
        has_requirements: bool,
    ) -> Option<anyhow::Result<JobPage>> {
        let jid = &detail.jid;
        match section {
            JobSection::Skew => Some(self.skew(detail).map(JobPage::Skew)),
            JobSection::Configuration => Some(
                self.get::<JobConfig>(&format!("/jobs/{jid}/config"))
                    .map(|config| {
                        let path = format!("/jobs/{jid}/resource-requirements");
                        // Extra: failing to get them must not hide the configuration.
                        let requirements = has_requirements.then(|| self.get(&path).ok());
                        JobPage::Configuration(config.execution_config, requirements.flatten())
                    }),
            ),
            JobSection::Accumulators => Some(
                self.get::<JobAccumulators>(&format!("/jobs/{jid}/accumulators"))
                    .map(|job| JobPage::Accumulators(job.user_task_accumulators)),
            ),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::serve;

    #[test]
    fn loads_only_the_open_page() {
        let client = serve(&[
            (
                "/jobs/j/config",
                r#"{"jid":"j","execution-config":{"restart-strategy":"Cluster level default",
                    "job-parallelism":4,"object-reuse-mode":true,
                    "user-config":{"input":"orders","flag":null}}}"#,
            ),
            (
                "/jobs/j/accumulators",
                r#"{"job-accumulators":[],"serialized-user-task-accumulators":{},
                    "user-task-accumulators":[{"name":"rows","type":"LongCounter","value":"7"}]}"#,
            ),
            (
                "/jobs/j/resource-requirements",
                r#"{"v":{"parallelism":{"lowerBound":1,"upperBound":4}}}"#,
            ),
        ]);

        let detail = JobDetail {
            jid: "j".into(),
            ..JobDetail::default()
        };

        let Some(Ok(JobPage::Configuration(config, Some(requirements)))) =
            client.job_page(&detail, JobSection::Configuration, true)
        else {
            panic!("expected the configuration");
        };
        assert_eq!(
            (config.job_parallelism, config.object_reuse_mode),
            (4, true)
        );
        assert_eq!(requirements["v"].parallelism.upper_bound, 4);
        assert!(matches!(
            client.job_page(&detail, JobSection::Configuration, false),
            Some(Ok(JobPage::Configuration(_, None)))
        ));
        assert_eq!(config.user_config["input"].as_deref(), Some("orders"));
        assert_eq!(config.user_config["flag"], None);

        let Some(Ok(JobPage::Accumulators(accumulators))) =
            client.job_page(&detail, JobSection::Accumulators, false)
        else {
            panic!("expected the accumulators");
        };
        assert_eq!(accumulators[0].value, "7");
        assert!(
            client
                .job_page(&detail, JobSection::Vertices, false)
                .is_none()
        );
    }

    #[test]
    fn leaves_out_a_vertex_flink_has_not_measured() {
        let client = serve(&[
            (
                "/jobs/j/vertices/a/subtasks/metrics?get=numRecordsIn,numRecordsInPerSecond&agg=skew,max,avg",
                r#"[{"id":"numRecordsIn","max":59583.0,"avg":17500.0,"skew":100.0},
                    {"id":"numRecordsInPerSecond","max":"NaN","avg":"NaN","skew":"NaN"}]"#,
            ),
            (
                "/jobs/j/vertices/b/subtasks/metrics?get=numRecordsIn,numRecordsInPerSecond&agg=skew,max,avg",
                "[]",
            ),
        ]);
        let vertex = |id: &str| crate::api::Vertex {
            id: id.into(),
            ..Default::default()
        };
        let detail = JobDetail {
            jid: "j".into(),
            // Flink answers 404 for the last one.
            vertices: vec![vertex("a"), vertex("b"), vertex("gone")],
            ..JobDetail::default()
        };

        let skew = client.skew(&detail).unwrap();

        assert_eq!(skew.len(), 1);
        assert_eq!(skew["a"].total.percent, Some(100.0));
        assert_eq!(skew["a"].now, Skew::default(), "not reported");
    }
}
