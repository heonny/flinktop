//! The Job section: configuration, accumulators and data skew. The graph is drawn by a
//! module of its own.

use std::collections::BTreeMap;

use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::Block;

use super::drilldown::{ScrollTable, render_scroll_table};
use super::fields::{self, Group};
use super::hits::Hit;
use super::{Scroll, column_widths, fitted_row, format_rate, panel_tabs};
use crate::api::{
    Accumulator, ExecutionConfig, JobDetail, JobPage, JobSection, ResourceRequirements, Skew,
    Vertex, VertexSkew,
};

pub fn render(
    frame: &mut Frame,
    area: Rect,
    (page, detail): (&JobPage, &JobDetail),
    section: JobSection,
    scroll: &mut Scroll,
) {
    let groups = match page {
        JobPage::Skew(skew) => {
            render_skew(frame, area, (skew, detail), scroll);
            return;
        }
        JobPage::Configuration(config, requirements) => {
            let mut groups = configuration(config);
            groups.extend(requirements.as_ref().map(|r| requirement_group(r, detail)));
            groups
        }
        JobPage::Accumulators(accumulators) => vec![accumulator_group(accumulators)],
    };
    fields::render(frame, area, tab_bar(section, area), groups, scroll);
}

pub fn tab_bar(selected: JobSection, area: Rect) -> Line<'static> {
    let tabs = [
        ("Configuration", JobSection::Configuration),
        ("Accumulators", JobSection::Accumulators),
        ("Graph", JobSection::Graph),
        ("Data Skew", JobSection::Skew),
    ];
    let tabs = tabs.map(|(title, section)| (title, section == selected, Hit::Page(section)));
    panel_tabs(area, " ".to_owned(), &tabs)
}

/// From here on a warning color: the busiest subtasks do far more than their share.
const SKEWED: f64 = 50.0;

/// The vertices with the most uneven input first, by what they receive now, or by the
/// total where Flink has no rate. A source receives no records from
/// Flink, so it has no skew to show and comes last.
fn render_skew(
    frame: &mut Frame,
    area: Rect,
    (skew, detail): (&BTreeMap<String, VertexSkew>, &JobDetail),
    scroll: &mut Scroll,
) {
    let widths = vec![
        Constraint::Length(3),
        Constraint::Fill(1),
        Constraint::Length(4),
        Constraint::Length(5),
        Constraint::Length(16),
        Constraint::Length(6),
        Constraint::Length(16),
    ];
    let columns = column_widths(area, &widths);
    let rows = by_skew(skew, detail)
        .into_iter()
        .map(|(number, vertex, skew)| {
            let cells = [
                Span::raw(number.to_string()),
                Span::raw(vertex.name.as_str()),
                Span::raw(vertex.parallelism.to_string()),
                percent_span(skew.now),
                Span::raw(busiest_text(skew.now)),
                percent_span(skew.total),
                Span::raw(busiest_text(skew.total)),
            ];
            fitted_row(cells, &columns)
        });
    let header = [
        "#",
        "VERTEX",
        "PAR",
        "NOW",
        "BUSIEST/AVG",
        "TOTAL",
        "BUSIEST/AVG",
    ];
    let table = ScrollTable {
        header: &header,
        rows: rows.collect(),
        widths,
    };
    let note = " records received per subtask, now per second ";
    let block = Block::bordered()
        .title(tab_bar(JobSection::Skew, area))
        .title_bottom(note);
    render_scroll_table(frame, area, block, table, scroll);
}

fn by_skew<'a>(
    skew: &BTreeMap<String, VertexSkew>,
    detail: &'a JobDetail,
) -> Vec<(usize, &'a Vertex, VertexSkew)> {
    let mut rows: Vec<_> = (1..)
        .zip(&detail.vertices)
        .map(|(number, vertex)| {
            let measured = skew.get(&vertex.id);
            let known = |skew: Skew| match skew.busiest {
                Some(busiest) if busiest > 0.0 && vertex.parallelism > 1 => skew,
                _ => Skew::default(),
            };
            let skew = measured.map_or_else(VertexSkew::default, |measured| VertexSkew {
                now: known(measured.now),
                total: known(measured.total),
            });
            (number, vertex, skew)
        })
        .collect();
    let percent = |skew: &VertexSkew| {
        let total = skew.total.percent;
        (
            skew.now.percent.or(total).unwrap_or(-1.0),
            total.unwrap_or(-1.0),
        )
    };
    rows.sort_by(|(_, _, a), (_, _, b)| {
        let ((now_a, total_a), (now_b, total_b)) = (percent(a), percent(b));
        now_b.total_cmp(&now_a).then(total_b.total_cmp(&total_a))
    });
    rows
}

fn percent_span(skew: Skew) -> Span<'static> {
    match skew.percent {
        Some(percent) if percent >= SKEWED => format!("{percent:.0}%").yellow().bold(),
        Some(percent) => format!("{percent:.0}%").into(),
        None => "-".into(),
    }
}

fn busiest_text(skew: Skew) -> String {
    match (skew.busiest, skew.average) {
        (Some(busiest), Some(average)) => {
            format!(
                "{}/{}",
                format_rate(Some(busiest)),
                format_rate(Some(average))
            )
        }
        _ => "-".to_owned(),
    }
}

fn requirement_group(requirements: &ResourceRequirements, detail: &JobDetail) -> Group {
    let fields = (1..).zip(&detail.vertices).filter_map(|(number, vertex)| {
        let bounds = &requirements.get(&vertex.id)?.parallelism;
        let name = format!("#{number} {}", vertex.name);
        let range = format!("{} to {}", bounds.lower_bound, bounds.upper_bound);
        Some((name, range))
    });
    Group {
        heading: Some("Parallelism the adaptive scheduler may choose"),
        fields: fields.collect(),
        empty: "Not reported.",
    }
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
    fn lists_the_most_skewed_vertex_first_and_what_has_no_skew_last() {
        let vertex = |id: &str, parallelism| Vertex {
            id: id.into(),
            parallelism,
            ..Vertex::default()
        };
        let detail = JobDetail {
            vertices: vec![
                vertex("source", 4),
                vertex("even", 4),
                vertex("hot", 4),
                vertex("single", 1),
                vertex("idle", 4),
            ],
            ..JobDetail::default()
        };
        let skew = |percent, busiest| Skew {
            percent: Some(percent),
            busiest: Some(busiest),
            average: Some(1.0),
        };
        let measured = [
            ("source", skew(0.0, 0.0)),
            ("even", skew(3.0, 10.0)),
            ("hot", skew(90.0, 10.0)),
            ("single", skew(0.0, 10.0)),
        ]
        .map(|(id, skew)| {
            let vertex = VertexSkew {
                now: skew,
                total: skew,
            };
            (id.to_owned(), vertex)
        })
        .into();
        let mut measured: BTreeMap<String, VertexSkew> = measured;
        let idle = VertexSkew {
            now: Skew::default(),
            total: skew(95.0, 10.0),
        };
        measured.insert("idle".into(), idle);

        let rows: Vec<_> = by_skew(&measured, &detail)
            .into_iter()
            .map(|(number, vertex, skew)| (number, vertex.id.as_str(), skew.now.percent))
            .collect();

        assert_eq!(
            rows,
            [
                (5, "idle", None),
                (3, "hot", Some(90.0)),
                (2, "even", Some(3.0)),
                (1, "source", None),
                (4, "single", None),
            ]
        );
    }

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
