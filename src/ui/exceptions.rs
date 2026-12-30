use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState};
use unicode_width::UnicodeWidthChar;

use super::{Scroll, clock::Clock};
use super::{clamp_scroll, column_widths, fitted_row, format_ago, message};
use crate::api::{ExceptionEntry, ExceptionHistory};

pub fn render(
    frame: &mut Frame,
    area: Rect,
    (history, clock): (&ExceptionHistory, Clock),
    selection: &mut TableState,
    scroll: &mut Scroll,
) {
    if history.entries.is_empty() {
        frame.render_widget(message("No exceptions recorded for this job."), area);
        return;
    }
    // The stack trace is what someone opens this section for, so it gets most of the room.
    let [table_area, panel] =
        Layout::vertical([Constraint::Fill(2), Constraint::Fill(3)]).areas(area);
    let table = entries_table(history, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    super::record_rows(table_area, selection, history.entries.len());
    let selected = selection
        .selected()
        .and_then(|row| history.entries.get(row).map(|entry| (row, entry)));
    render_panel(frame, panel, selected, clock, scroll);
}

fn entries_table(history: &ExceptionHistory, area: Rect) -> Table<'_> {
    let widths = [
        Constraint::Length(12),
        Constraint::Fill(3),
        Constraint::Fill(2),
        Constraint::Fill(1),
    ];
    let columns = column_widths(area, &widths);
    let rows = history.entries.iter().map(|entry| {
        let cells: [Span; 4] = [
            format_ago(entry.timestamp).into(),
            short_summary(entry).red(),
            task_text(entry).into(),
            entry.endpoint.as_deref().unwrap_or("-").into(),
        ];
        fitted_row(cells, &columns)
    });
    let mut title = format!(" Exceptions (latest {}", history.entries.len());
    if history.truncated {
        title.push_str(", older ones not kept");
    }
    title.push_str(") ");
    Table::new(rows, widths)
        .header(Row::new(["TIME", "EXCEPTION", "TASK", "LOCATION"]).bold())
        .block(Block::bordered().title(title))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

/// The summary without the exception's package, which would take most of a narrow
/// column; the panel title keeps the full name.
fn short_summary(entry: &ExceptionEntry) -> &str {
    let summary = entry.summary();
    let package_len = entry
        .exception_name
        .rfind('.')
        .filter(|_| summary.starts_with(entry.exception_name.as_str()))
        .map_or(0, |dot| dot + 1);
    &summary[package_len..]
}

fn task_text(entry: &ExceptionEntry) -> String {
    let task = entry.task_name.as_deref().unwrap_or("(global failure)");
    match entry.concurrent_exceptions.len() {
        0 => task.to_owned(),
        others => format!("{task} +{others}"),
    }
}

/// Failure labels, the tasks that failed in the same incident, then the stack trace,
/// cut into rows of the panel's width so the row count, and with it the scroll range,
/// is exact.
fn render_panel(
    frame: &mut Frame,
    area: Rect,
    selected: Option<(usize, &ExceptionEntry)>,
    clock: Clock,
    scroll: &mut Scroll,
) {
    let Some((row, entry)) = selected else {
        frame.render_widget(Block::bordered(), area);
        return;
    };
    let width = usize::from(area.width.saturating_sub(2));
    let mut lines: Vec<Line> = Vec::new();
    if !entry.failure_labels.is_empty() {
        let labels: Vec<String> = entry
            .failure_labels
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        push_wrapped(
            &mut lines,
            &format!("labels {}", labels.join(", ")),
            width,
            Style::new(),
        );
    }
    for other in &entry.concurrent_exceptions {
        let text = format!(
            "also failed: {} at {}: {}",
            task_text(other),
            other.endpoint.as_deref().unwrap_or("-"),
            other.summary()
        );
        push_wrapped(&mut lines, &text, width, Style::new().yellow());
    }
    for (index, line) in entry.stacktrace.lines().enumerate() {
        let style = if index == 0 {
            Style::new().red()
        } else {
            Style::new()
        };
        // A tab has no display width of its own, so frames would lose their indent.
        push_wrapped(&mut lines, &line.replace('\t', "    "), width, style);
    }

    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    let title = format!(
        " #{} {}{} ",
        row + 1,
        entry.exception_name,
        clock.after_comma(entry.timestamp)
    );
    let mut block = Block::bordered().title(title);
    if let Some(range) = clamp_scroll(scroll, rows, area.height.saturating_sub(2)) {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
    frame.render_widget(
        Paragraph::new(lines).scroll((scroll.top, 0)).block(block),
        area,
    );
}

fn push_wrapped(lines: &mut Vec<Line<'static>>, text: &str, width: usize, style: Style) {
    lines.extend(
        wrap_hard(text, width)
            .into_iter()
            .map(|row| Line::styled(row, style)),
    );
}

/// Splits at the display width, mid-word if need be: a stack frame has few spaces to
/// break at, and an exact row count keeps the scroll range right.
pub fn wrap_hard(text: &str, width: usize) -> Vec<String> {
    let mut rows = Vec::new();
    let mut row = String::new();
    let mut used = 0;
    for ch in text.chars() {
        let ch_width = ch.width().unwrap_or(0);
        if used + ch_width > width && !row.is_empty() {
            rows.push(std::mem::take(&mut row));
            used = 0;
        }
        row.push(ch);
        used += ch_width;
    }
    rows.push(row);
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_summary_drops_the_package_only_when_the_summary_starts_with_it() {
        let entry = |name: &str, stacktrace: &str| ExceptionEntry {
            exception_name: name.to_owned(),
            stacktrace: stacktrace.to_owned(),
            ..ExceptionEntry::default()
        };
        let timeout = entry(
            "java.util.TimeoutException",
            "java.util.TimeoutException: late\n\tat X",
        );
        assert_eq!(short_summary(&timeout), "TimeoutException: late");
        let wrapped = entry("a.Outer", "b.Cause: boom");
        assert_eq!(short_summary(&wrapped), "b.Cause: boom");
        assert_eq!(short_summary(&entry("a.b.Global", "")), "Global");
    }

    #[test]
    fn wrap_hard_splits_at_display_width() {
        assert_eq!(wrap_hard("abcdef", 4), ["abcd", "ef"]);
        assert_eq!(wrap_hard("", 4), [""]);
        assert_eq!(wrap_hard("작업이름", 5), ["작업", "이름"]);
        assert_eq!(wrap_hard("abc", 0), ["a", "b", "c"]);
    }
}
