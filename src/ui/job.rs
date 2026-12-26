//! The Job section: the job's configuration and its accumulators.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::Line;

use super::fields::{self, Group};
use super::panel_tabs;
use crate::api::{Accumulator, ExecutionConfig, JobPage};

pub fn render(frame: &mut Frame, area: Rect, page: &JobPage, scroll: &mut u16) {
    let groups = match page {
        JobPage::Configuration(config) => configuration(config),
        JobPage::Accumulators(accumulators) => vec![accumulator_group(accumulators)],
    };
    fields::render(frame, area, tab_bar(page), groups, scroll);
}

fn tab_bar(page: &JobPage) -> Line<'static> {
    let is_configuration = matches!(page, JobPage::Configuration(_));
    let tabs = [
        ("Configuration", is_configuration),
        ("Accumulators", !is_configuration),
    ];
    panel_tabs(" ".to_owned(), &tabs)
}

fn configuration(config: &ExecutionConfig) -> Vec<Group> {
    // -1 is Flink's `PARALLELISM_DEFAULT`: the job leaves it to the cluster.
    let parallelism = match config.job_parallelism {
        parallelism if parallelism > 0 => parallelism.to_string(),
        _ => "not set".to_owned(),
    };
    let execution = [
        ("Restart strategy", config.restart_strategy.clone()),
        ("Parallelism", parallelism),
        ("Object reuse", config.object_reuse_mode.to_string()),
    ];
    let parameters = config
        .user_config
        .iter()
        .map(|(name, value)| (name.clone(), value.clone().unwrap_or_default()));
    vec![
        Group {
            heading: Some("Execution"),
            fields: execution
                .map(|(name, value)| (name.to_owned(), value))
                .into(),
            empty: "",
        },
        Group {
            heading: Some("User parameters"),
            fields: parameters.collect(),
            empty: "None. A job sets them with setGlobalJobParameters.",
        },
    ]
}

fn accumulator_group(accumulators: &[Accumulator]) -> Group {
    let fields = accumulators
        .iter()
        .map(|a| (a.name.clone(), format!("{}  {}", a.value, a.kind)));
    Group {
        heading: None,
        fields: fields.collect(),
        empty: "This job has no user accumulators.",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shows_a_parallelism_left_to_the_cluster_as_not_set() {
        let parallelism = |job_parallelism| {
            let config = ExecutionConfig {
                job_parallelism,
                ..ExecutionConfig::default()
            };
            configuration(&config)[0].fields[1].1.clone()
        };

        assert_eq!(parallelism(-1), "not set");
        assert_eq!(parallelism(4), "4");
    }
}
