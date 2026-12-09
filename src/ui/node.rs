use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState, Tabs};

use super::{MUTED, column_widths, fitted_row, format_ago, format_bytes, message};
use crate::api::{LogFile, NodeTab};
use crate::node::{NodeBody, NodeView};
use crate::viewer::TextViewer;

pub fn render(frame: &mut Frame, area: Rect, view: &mut NodeView) {
    let [tabs, content] =
        Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(area);
    let label = Line::from(format!(" {} ", view.node.label()).bold());
    let [label_area, tab_bar] = Layout::horizontal([
        Constraint::Length(label.width() as u16 + 1),
        Constraint::Fill(1),
    ])
    .areas(tabs);
    frame.render_widget(label, label_area);
    frame.render_widget(
        Tabs::new([" 1 Log ", " 2 Stdout ", " 3 Log List ", " 4 Thread Dump "])
            .select(view.tab_index())
            .highlight_style(Style::new().add_modifier(Modifier::REVERSED)),
        tab_bar,
    );

    let title = match &view.tab {
        NodeTab::Log => "log".to_owned(),
        NodeTab::Stdout => "stdout".to_owned(),
        NodeTab::LogList => "log files".to_owned(),
        NodeTab::LogFile(name) => name.clone(),
        NodeTab::ThreadDump => "thread dump".to_owned(),
    };
    match &mut view.body {
        NodeBody::Loading => frame.render_widget(message(format!("Loading {title}...")), content),
        NodeBody::Failed(error) => frame.render_widget(message(error.as_str().yellow()), content),
        NodeBody::Files(files) => render_files(frame, content, files, &mut view.files),
        NodeBody::Text {
            viewer,
            total_bytes,
        } => render_text(
            frame,
            content,
            viewer,
            &title,
            *total_bytes,
            view.search_input.as_deref(),
        ),
    }
}

fn render_files(frame: &mut Frame, area: Rect, files: &[LogFile], selection: &mut TableState) {
    if files.is_empty() {
        frame.render_widget(
            message(
                "No log files. Flink lists files only when it logs to files; in containers \
                 it usually logs to the console, so read it with `docker logs` or \
                 `kubectl logs`."
                    .yellow(),
            ),
            area,
        );
        return;
    }
    let widths = [
        Constraint::Fill(1),
        Constraint::Length(10),
        Constraint::Length(12),
    ];
    let columns = column_widths(area, &widths);
    let rows = files.iter().map(|file| {
        let size = i64::try_from(file.size).unwrap_or(i64::MAX);
        let cells: [Span; 3] = [
            file.name.as_str().into(),
            format_bytes(size).into(),
            format_ago(file.mtime).into(),
        ];
        fitted_row(cells, &columns)
    });
    let table = Table::new(rows, widths)
        .header(Row::new(["NAME", "SIZE", "MODIFIED"]).bold())
        .block(Block::bordered().title(format!(" Log files ({}) ", files.len())))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
    frame.render_stateful_widget(table, area, selection);
}

fn render_text(
    frame: &mut Frame,
    area: Rect,
    viewer: &mut TextViewer,
    title: &str,
    total_bytes: u64,
    search_input: Option<&str>,
) {
    let block = Block::bordered();
    let inner = block.inner(area);
    viewer.layout(inner.width, inner.height.saturating_sub(1));
    let text = viewer.text();
    let lines: Vec<Line> = viewer
        .visible_rows()
        .iter()
        .map(|row| highlighted(text, row.clone(), &viewer.matches_in(row.clone())))
        .collect();

    let rows = match viewer.position() {
        Some((first, last, total)) => format!("rows {first}-{last} of {total} "),
        None => "empty ".to_owned(),
    };
    let mut title_spans = vec![Span::raw(format!(" {title} ")), rows.fg(MUTED)];
    if (text.len() as u64) < total_bytes {
        title_spans.push(
            format!(
                "last {} of {} ",
                format_bytes(text.len() as i64),
                format_bytes(i64::try_from(total_bytes).unwrap_or(i64::MAX))
            )
            .yellow(),
        );
    }
    if viewer.follow {
        title_spans.push(" FOLLOW ".black().on_green());
    }
    let [body, footer] =
        Layout::vertical([Constraint::Fill(1), Constraint::Length(1)]).areas(inner);
    frame.render_widget(block.title(Line::from(title_spans)), area);
    frame.render_widget(Paragraph::new(lines), body);

    let footer_line = match (search_input, &viewer.notice, &viewer.search) {
        (Some(input), _, _) => Line::from(vec!["/".bold(), input.into(), "█".into()]),
        (None, Some(notice), _) => Line::from(notice.as_str().yellow()),
        (None, None, Some(query)) => {
            Line::from(format!("search: {query}  n/N next/previous, esc clear").fg(MUTED))
        }
        (None, None, None) => Line::default(),
    };
    frame.render_widget(footer_line, footer);
}

/// One screen row with each search match on a yellow background.
fn highlighted<'a>(
    text: &'a str,
    row: std::ops::Range<usize>,
    matches: &[std::ops::Range<usize>],
) -> Line<'a> {
    let highlight = Style::new().fg(Color::Black).bg(Color::Yellow);
    let mut spans = Vec::new();
    let mut at = row.start;
    for found in matches {
        spans.push(Span::raw(&text[at..found.start]));
        spans.push(Span::styled(&text[found.clone()], highlight));
        at = found.end;
    }
    spans.push(Span::raw(&text[at..row.end]));
    Line::from(spans)
}
