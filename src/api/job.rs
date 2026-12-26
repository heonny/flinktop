//! What belongs to a job as a whole rather than to its vertices.

use std::collections::BTreeMap;

use serde::Deserialize;

use super::{Accumulator, Client, JobSection};

pub enum JobPage {
    Configuration(ExecutionConfig),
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
    ) -> Option<anyhow::Result<JobPage>> {
        match section {
            JobSection::Configuration => Some(
                self.get::<JobConfig>(&format!("/jobs/{jid}/config"))
                    .map(|config| JobPage::Configuration(config.execution_config)),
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
        ]);

        let Some(Ok(JobPage::Configuration(config))) =
            client.job_page("j", JobSection::Configuration)
        else {
            panic!("expected the configuration");
        };
        assert_eq!(
            (config.job_parallelism, config.object_reuse_mode),
            (4, true)
        );
        assert_eq!(config.user_config["input"].as_deref(), Some("orders"));
        assert_eq!(config.user_config["flag"], None);

        let Some(Ok(JobPage::Accumulators(accumulators))) =
            client.job_page("j", JobSection::Accumulators)
        else {
            panic!("expected the accumulators");
        };
        assert_eq!(accumulators[0].value, "7");
        assert!(client.job_page("j", JobSection::Vertices).is_none());
    }
}
