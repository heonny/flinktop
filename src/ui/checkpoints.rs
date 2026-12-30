use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState, Wrap};

use super::fields::{self, Group};
use super::hits::Hit;
use super::{
    MUTED, column_widths, fitted_row, format_ago, format_bytes, format_millis, message, panel_tabs,
};
use super::{Scroll, clock::Clock};
use crate::CheckpointTab;
use crate::api::{CheckpointConfig, CheckpointEntry, Checkpoints, Externalization};

pub fn render(
    frame: &mut Frame,
    area: Rect,
    checkpoints: &Checkpoints,
    (tab, clock): (CheckpointTab, Clock),
    selection: &mut TableState,
    scroll: &mut Scroll,
) {
    if !checkpoints.is_enabled() {
        frame.render_widget(message("Checkpointing is not enabled for this job."), area);
        return;
    }
    let [summary, rest] =
        Layout::vertical([Constraint::Length(7), Constraint::Fill(1)]).areas(area);
    frame.render_widget(summary_paragraph(checkpoints), summary);
    match tab {
        CheckpointTab::History => {
            render_history(frame, rest, &checkpoints.stats.history, clock, selection);
        }
        CheckpointTab::Configuration => {
            let fields = configuration(&checkpoints.config)
                .into_iter()
                .map(|(option, value)| (option.to_owned(), value));
            let group = Group {
                heading: None,
                fields: fields.collect(),
                empty: "",
            };
            fields::render(frame, rest, tab_bar(tab, rest), vec![group], scroll);
        }
    }
}

fn render_history(
    frame: &mut Frame,
    area: Rect,
    history: &[CheckpointEntry],
    clock: Clock,
    selection: &mut TableState,
) {
    let [table_area, panel] =
        Layout::vertical([Constraint::Fill(1), Constraint::Length(5)]).areas(area);
    let table = history_table(history, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    super::record_rows(table_area, selection, history.len());
    let selected = selection.selected().and_then(|row| history.get(row));
    frame.render_widget(entry_panel(selected, clock), panel);
}

fn tab_bar(selected: CheckpointTab, area: Rect) -> Line<'static> {
    let tab = |title, tab| (title, selected == tab, Hit::CheckpointTab(tab));
    let tabs = [
        tab("History", CheckpointTab::History),
        tab("Configuration", CheckpointTab::Configuration),
    ];
    panel_tabs(area, " ".to_owned(), &tabs)
}

/// Every field Flink reports, under the option that sets it.
fn configuration(config: &CheckpointConfig) -> Vec<(&'static str, String)> {
    // Flink reports `Long.MAX_VALUE` for an interval that is not set.
    let interval = if config.has_interval() {
        format_millis(config.interval)
    } else {
        "not set".to_owned()
    };
    let aligned_timeout = match config.aligned_checkpoint_timeout {
        0 if config.unaligned_checkpoints => "0, always unaligned".to_owned(),
        timeout => format_millis(timeout),
    };
    let retention = match &config.externalization {
        Externalization { enabled: false, .. } => "NO_EXTERNALIZED_CHECKPOINTS",
        Externalization {
            delete_on_cancellation: true,
            ..
        } => "DELETE_ON_CANCELLATION",
        _ => "RETAIN_ON_CANCELLATION",
    };
    vec![
        ("execution.checkpointing.mode", config.mode.clone()),
        ("execution.checkpointing.interval", interval),
        (
            "execution.checkpointing.timeout",
            format_millis(config.timeout),
        ),
        (
            "execution.checkpointing.min-pause",
            format_millis(config.min_pause),
        ),
        (
            "execution.checkpointing.max-concurrent-checkpoints",
            config.max_concurrent.to_string(),
        ),
        (
            "execution.checkpointing.tolerable-failed-checkpoints",
            config.tolerable_failed_checkpoints.to_string(),
        ),
        (
            "execution.checkpointing.unaligned.enabled",
            config.unaligned_checkpoints.to_string(),
        ),
        (
            "execution.checkpointing.aligned-checkpoint-timeout",
            aligned_timeout,
        ),
        (
            "execution.checkpointing.externalized-checkpoint-retention",
            retention.to_owned(),
        ),
        (
            "execution.checkpointing.checkpoints-after-tasks-finish",
            config.checkpoints_after_tasks_finish.to_string(),
        ),
        ("state.backend.type", config.state_backend.clone()),
        (
            "execution.checkpointing.storage",
            config.checkpoint_storage.clone(),
        ),
        (
            "state.changelog.enabled",
            config.state_changelog_enabled.to_string(),
        ),
        (
            "state.changelog.periodic-materialize.interval",
            format_millis(config.changelog_periodic_materialization_interval),
        ),
        ("state.changelog.storage", config.changelog_storage.clone()),
    ]
}

fn summary_paragraph(checkpoints: &Checkpoints) -> Paragraph<'_> {
    let counts = &checkpoints.stats.counts;
    let config = &checkpoints.config;
    let summary = &checkpoints.stats.summary;
    let failed = format!("failed {}", counts.failed);
    let mut lines = vec![
        Line::from(vec![
            format!("completed {}  ", counts.completed).green(),
            if counts.failed > 0 {
                failed.red().bold()
            } else {
                failed.into()
            },
            format!(
                "  in progress {}  restored {}",
                counts.in_progress, counts.restored
            )
            .into(),
        ]),
        Line::from(format!(
            "{}  every {}  timeout {}  unaligned {}  tolerable failures {}  {} / {}",
            config.mode,
            format_millis(config.interval),
            format_millis(config.timeout),
            if config.unaligned_checkpoints {
                "on"
            } else {
                "off"
            },
            config.tolerable_failed_checkpoints,
            config.state_backend,
            config.checkpoint_storage,
        )),
        Line::from(format!(
            "duration avg {}  max {}    size avg {}  max {}",
            format_millis(summary.end_to_end_duration.avg as i64),
            format_millis(summary.end_to_end_duration.max as i64),
            format_bytes(summary.checkpointed_size.avg as i64),
            format_bytes(summary.checkpointed_size.max as i64),
        )),
        last_failure_line(checkpoints.stats.latest.failed.as_ref()),
    ];
    if let Some(restored) = &checkpoints.stats.latest.restored {
        lines.push(Line::from(format!(
            "restored from {} #{} {}  {}",
            if restored.is_savepoint {
                "savepoint"
            } else {
                "checkpoint"
            },
            restored.id,
            format_ago(restored.restore_timestamp),
            restored.external_path.as_deref().unwrap_or(""),
        )));
    }
    Paragraph::new(lines).block(Block::bordered().title(" Checkpoints "))
}

fn last_failure_line(failed: Option<&CheckpointEntry>) -> Line<'_> {
    let Some(failed) = failed else {
        return Line::from("last failure  none".fg(MUTED));
    };
    Line::from(vec![
        format!(
            "last failure  #{} {}  ",
            failed.id,
            format_ago(failed.trigger_timestamp)
        )
        .into(),
        failed.failure_message.as_deref().unwrap_or("-").red(),
    ])
}

fn history_table(history: &[CheckpointEntry], area: Rect) -> Table<'_> {
    let widths = [
        Constraint::Length(8),
        Constraint::Length(11),
        Constraint::Length(14),
        Constraint::Length(12),
        Constraint::Length(9),
        Constraint::Length(10),
        Constraint::Length(9),
        Constraint::Fill(1),
    ];
    let columns = column_widths(area, &widths);
    let rows = history.iter().map(|entry| {
        let cells: [Span; 8] = [
            entry.id.to_string().into(),
            Span::styled(entry.status.as_str(), status_style(&entry.status)),
            entry.checkpoint_type.as_str().into(),
            format_ago(entry.trigger_timestamp).into(),
            format_millis(entry.end_to_end_duration).into(),
            format_bytes(entry.checkpointed_size).into(),
            format!("{}/{}", entry.num_acknowledged_subtasks, entry.num_subtasks).into(),
            entry.failure_message.as_deref().unwrap_or("").red(),
        ];
        fitted_row(cells, &columns)
    });
    let header = [
        "ID",
        "STATUS",
        "TYPE",
        "TRIGGERED",
        "DURATION",
        "SIZE",
        "ACKED",
        "FAILURE",
    ];
    Table::new(rows, widths)
        .header(Row::new(header).bold())
        .block(Block::bordered().title(tab_bar(CheckpointTab::History, area)))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

fn entry_panel(entry: Option<&CheckpointEntry>, clock: Clock) -> Paragraph<'_> {
    let Some(entry) = entry else {
        return message("");
    };
    let mut lines = vec![Line::from(format!(
        "{}  {}  triggered {}  acked {}/{}",
        entry.checkpoint_type,
        entry.status,
        format_ago(entry.trigger_timestamp),
        entry.num_acknowledged_subtasks,
        entry.num_subtasks,
    ))];
    if let Some(failure) = &entry.failure_message {
        lines.push(Line::from(failure.as_str().red()));
    }
    if let Some(path) = &entry.external_path {
        lines.push(Line::from(vec!["path ".fg(MUTED), path.as_str().into()]));
    }
    Paragraph::new(lines)
        .wrap(Wrap { trim: true })
        .block(Block::bordered().title(format!(
            " Checkpoint #{}{} ",
            entry.id,
            clock.after_comma(entry.trigger_timestamp)
        )))
}

pub fn status_style(status: &str) -> Style {
    match status {
        "COMPLETED" => Style::new().green(),
        "FAILED" => Style::new().red(),
        "IN_PROGRESS" => Style::new().yellow(),
        _ => Style::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_retention_flink_was_configured_with() {
        let retention = |enabled, delete_on_cancellation| {
            let config = CheckpointConfig {
                externalization: Externalization {
                    enabled,
                    delete_on_cancellation,
                },
                ..CheckpointConfig::default()
            };
            let option = "execution.checkpointing.externalized-checkpoint-retention";
            let mut values = configuration(&config).into_iter();
            values.find(|(name, _)| *name == option).unwrap().1
        };

        assert_eq!(retention(false, true), "NO_EXTERNALIZED_CHECKPOINTS");
        assert_eq!(retention(true, true), "DELETE_ON_CANCELLATION");
        assert_eq!(retention(true, false), "RETAIN_ON_CANCELLATION");
    }
}
