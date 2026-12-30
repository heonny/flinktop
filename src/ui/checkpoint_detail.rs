//! One checkpoint: its operators, and the subtasks of the selected one.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState};

use super::clock::Clock;
use super::{Scroll, checkpoints::status_style};
use super::{
    column_widths, drilldown, ellipsize, fitted_row, format_ago, format_bytes, format_millis,
};
use crate::api::{CheckpointEntry, CheckpointOperator, JobDetail, LoadedPanel, PanelTab, Vertex};

pub fn render(
    frame: &mut Frame,
    area: Rect,
    (checkpoint, detail, clock): (&CheckpointEntry, &JobDetail, Clock),
    panel: Option<&LoadedPanel>,
    selection: &mut TableState,
    scroll: &mut Scroll,
) {
    let [summary, table_area, panel_area] = Layout::vertical([
        Constraint::Length(5),
        Constraint::Fill(1),
        Constraint::Fill(1),
    ])
    .areas(area);
    let block = Block::bordered().title(format!(
        " Checkpoint #{}{} ",
        checkpoint.id,
        clock.after_comma(checkpoint.trigger_timestamp)
    ));
    let lines = summary_lines(checkpoint, block.inner(summary).width.into());
    frame.render_widget(Paragraph::new(lines).block(block), summary);

    let operators: Vec<_> = checkpoint.operators(detail).collect();
    let table = operators_table(checkpoint, &operators, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    super::record_rows(table_area, selection, operators.len());

    let selected = selection.selected().and_then(|row| operators.get(row));
    let Some((number, vertex, _)) = selected else {
        frame.render_widget(Block::bordered(), panel_area);
        return;
    };
    let block = Block::bordered().title(format!(" #{number} {} ", vertex.name));
    let wanted = PanelTab::Checkpoint(checkpoint.id);
    let wanted = (vertex.id.as_str(), &wanted);
    if let Some(data) = drilldown::loaded_data(frame, panel_area, &block, wanted, panel) {
        drilldown::render(frame, panel_area, block, data, scroll);
    }
}

/// Three lines cut to the width, so that none pushes another out of the box. The history's
/// panel shows a long failure message in full.
fn summary_lines(checkpoint: &CheckpointEntry, width: usize) -> Vec<Line<'_>> {
    let status = Span::styled(checkpoint.status.as_str(), status_style(&checkpoint.status));
    let progress = format!(
        "  {}  triggered {}  acked {}/{} in {}",
        checkpoint.checkpoint_type,
        format_ago(checkpoint.trigger_timestamp),
        checkpoint.num_acknowledged_subtasks,
        checkpoint.num_subtasks,
        format_millis(checkpoint.end_to_end_duration),
    );
    let progress = ellipsize(
        progress.into(),
        width.saturating_sub(checkpoint.status.len()),
    );
    let mut lines = vec![Line::from(vec![status, progress])];
    if let Some(failure) = &checkpoint.failure_message {
        lines.push(Line::from(ellipsize(failure.as_str().red(), width)));
    } else if let Some(path) = &checkpoint.external_path {
        lines.push(Line::from(ellipsize(format!("path {path}").into(), width)));
    }
    let sizes = format!(
        "size {}  full {}  in-flight processed {}  persisted {}",
        format_bytes(checkpoint.checkpointed_size),
        format_bytes(checkpoint.state_size),
        format_bytes(checkpoint.processed_data),
        format_bytes(checkpoint.persisted_data),
    );
    lines.push(Line::from(ellipsize(sizes.into(), width)));
    lines
}

fn operators_table<'a>(
    checkpoint: &CheckpointEntry,
    operators: &[(usize, &'a Vertex, &CheckpointOperator)],
    area: Rect,
) -> Table<'a> {
    let widths = [
        Constraint::Length(3),
        Constraint::Fill(1),
        Constraint::Length(9),
        Constraint::Length(8),
        Constraint::Length(9),
        Constraint::Length(9),
        Constraint::Length(9),
        Constraint::Length(9),
    ];
    let columns = column_widths(area, &widths);
    let rows = operators.iter().map(|(number, vertex, operator)| {
        let acknowledged = format!(
            "{}/{}",
            operator.num_acknowledged_subtasks, operator.num_subtasks
        );
        let cells: [Span; 8] = [
            number.to_string().into(),
            vertex.name.as_str().into(),
            Span::styled(acknowledged, missing_style(checkpoint, operator)),
            format_millis(operator.end_to_end_duration).into(),
            format_bytes(operator.checkpointed_size).into(),
            format_bytes(operator.state_size).into(),
            format_bytes(operator.processed_data).into(),
            format_bytes(operator.persisted_data).into(),
        ];
        fitted_row(cells, &columns)
    });
    let header = [
        "#",
        "NAME",
        "ACKED",
        "DURATION",
        "SIZE",
        "FULL SIZE",
        "PROCESSED",
        "PERSISTED",
    ];
    Table::new(rows.collect::<Vec<_>>(), widths)
        .header(Row::new(header).bold())
        .block(Block::bordered().title(format!(" Operators ({}) ", operators.len())))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

/// Operators the checkpoint waits for, or failed waiting for.
fn missing_style(checkpoint: &CheckpointEntry, operator: &CheckpointOperator) -> Style {
    if operator.num_acknowledged_subtasks >= operator.num_subtasks {
        Style::new()
    } else if checkpoint.is_finished() {
        Style::new().red().bold()
    } else {
        Style::new().yellow()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_summary_of_a_failure_fits_80_columns() {
        let checkpoint = CheckpointEntry {
            status: "FAILED".into(),
            checkpoint_type: "UNALIGNED_CHECKPOINT".into(),
            end_to_end_duration: 600_000,
            num_subtasks: 128,
            num_acknowledged_subtasks: 100,
            checkpointed_size: 125_276,
            failure_message: Some("Checkpoint expired before completing.".into()),
            ..CheckpointEntry::default()
        };

        let lines: Vec<String> = summary_lines(&checkpoint, 78)
            .iter()
            .map(ToString::to_string)
            .collect();

        assert_eq!(lines.len(), 3);
        assert!(lines[0].ends_with("acked 100/128 in 10m 00s"), "{lines:?}");
        assert_eq!(lines[1], "Checkpoint expired before completing.");
        assert!(lines[2].ends_with("persisted 0 B"), "{lines:?}");
    }
}
