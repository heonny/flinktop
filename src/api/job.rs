//! What belongs to a job as a whole rather than to its vertices.

use std::collections::BTreeMap;

use serde::Deserialize;

use super::{Accumulator, Client, JobSection};

pub enum JobPage {
    Configuration(ExecutionConfig, Option<ResourceRequirements>),
    Accumulators(Vec<Accumulator>),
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
    /// `None` for the sections that show something else.
    pub(super) fn job_page(
        &self,
        jid: &str,
        section: JobSection,
        has_requirements: bool,
    ) -> Option<anyhow::Result<JobPage>> {
        match section {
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

        let Some(Ok(JobPage::Configuration(config, Some(requirements)))) =
            client.job_page("j", JobSection::Configuration, true)
        else {
            panic!("expected the configuration");
        };
        assert_eq!(
            (config.job_parallelism, config.object_reuse_mode),
            (4, true)
        );
        assert_eq!(requirements["v"].parallelism.upper_bound, 4);
        assert!(matches!(
            client.job_page("j", JobSection::Configuration, false),
            Some(Ok(JobPage::Configuration(_, None)))
        ));
        assert_eq!(config.user_config["input"].as_deref(), Some("orders"));
        assert_eq!(config.user_config["flag"], None);

        let Some(Ok(JobPage::Accumulators(accumulators))) =
            client.job_page("j", JobSection::Accumulators, false)
        else {
            panic!("expected the accumulators");
        };
        assert_eq!(accumulators[0].value, "7");
        assert!(client.job_page("j", JobSection::Vertices, false).is_none());
    }
}
