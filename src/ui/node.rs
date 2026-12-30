use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState, Tabs};
use unicode_width::UnicodeWidthStr;

use super::clock::Clock;
use super::{MUTED, column_widths, ellipsize, fitted_row, format_ago, format_bytes, message};
use crate::api::{LogFile, NodeTab, Profile};
use crate::node::{NodeBody, NodeView};
use crate::viewer::TextViewer;

/// Two spaces on each side of a title and the divider after it, less the one space that
/// separates titles without them. A JobManager's seven tabs need more than 80 columns that
/// way, so a narrow terminal gets them close together.
const ROOMY_EXTRA: usize = 4;

fn tab_title(tab: &NodeTab) -> &'static str {
    match tab {
        NodeTab::Log => "Log",
        NodeTab::Stdout => "Stdout",
        NodeTab::LogList | NodeTab::LogFile(_) => "Log List",
        NodeTab::ThreadDump => "Thread Dump",
        NodeTab::Configuration => "Config",
        NodeTab::Environment => "Env",
        NodeTab::Metrics => "Metrics",
    }
}

pub fn render(frame: &mut Frame, area: Rect, view: &mut NodeView, clock: Clock) {
    let [tabs, content] =
        Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(area);
    let titles: Vec<String> = (1..)
        .zip(NodeTab::all(&view.node))
        .map(|(number, tab)| format!("{number} {}", tab_title(tab)))
        .collect();
    let compact: usize = titles.iter().map(|title| title.width() + 1).sum();
    // The tabs matter more than the end of a long id, which the Cluster view shows.
    let label_width = usize::from(tabs.width).saturating_sub(compact + 2);
    let label = ellipsize(view.node.label().bold(), label_width);
    let [label_area, tab_bar] = Layout::horizontal([
        Constraint::Length(label.width() as u16 + 2),
        Constraint::Fill(1),
    ])
    .areas(tabs);
    frame.render_widget(Line::from(vec![" ".into(), label]), label_area);
    let style = Style::new().add_modifier(Modifier::REVERSED);
    let widths = titles.iter().map(|title| title.width());
    let bar = if compact + ROOMY_EXTRA * titles.len() <= usize::from(tab_bar.width) {
        // A space around each title, and the padding of the widget around that.
        super::record_tabs(
            tab_bar,
            widths.map(|width| width + 2),
            (1, 1),
            super::number_key,
        );
        Tabs::new(titles.iter().map(|title| format!(" {title} ")))
    } else {
        super::record_tabs(tab_bar, widths, (0, 1), super::number_key);
        Tabs::new(titles).padding("", "").divider(" ")
    };
    frame.render_widget(bar.select(view.tab_index()).highlight_style(style), tab_bar);

    let title = match &view.tab {
        NodeTab::Log => "log".to_owned(),
        NodeTab::Stdout => "stdout".to_owned(),
        NodeTab::LogList => "log files".to_owned(),
        NodeTab::LogFile(name) => name.clone(),
        NodeTab::ThreadDump => "thread dump".to_owned(),
        NodeTab::Configuration => "configuration".to_owned(),
        NodeTab::Environment => "environment".to_owned(),
        NodeTab::Metrics => "metrics".to_owned(),
    };
    match &mut view.body {
        NodeBody::Loading => frame.render_widget(message(format!("Loading {title}...")), content),
        NodeBody::Failed(error) => frame.render_widget(message(error.as_str().yellow()), content),
        NodeBody::Files(files, profiles) => {
            let runs = profiles.as_deref().map_or(0, <[Profile]>::len);
            let height = match runs {
                0 => 0,
                runs => u16::try_from(runs + 3)
                    .unwrap_or(u16::MAX)
                    .min(content.height / 2),
            };
            let [files_area, profiles_area] =
                Layout::vertical([Constraint::Fill(1), Constraint::Length(height)]).areas(content);
            let is_profiling = profiles.is_some();
            render_files(
                frame,
                files_area,
                (files, is_profiling, clock),
                &mut view.files,
            );
            if let Some(profiles) = profiles.as_deref().filter(|p| !p.is_empty()) {
                render_profiles(frame, profiles_area, profiles);
            }
        }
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

fn render_files(
    frame: &mut Frame,
    area: Rect,
    (files, is_profiling, clock): (&[LogFile], bool, Clock),
    selection: &mut TableState,
) {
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
        Constraint::Length(if clock.is_known() { 19 } else { 0 }),
    ];
    let columns = column_widths(area, &widths);
    let rows = files.iter().map(|file| {
        let size = i64::try_from(file.size).unwrap_or(i64::MAX);
        let cells: [Span; 4] = [
            file.name.as_str().into(),
            format_bytes(size).into(),
            format_ago(file.mtime).into(),
            clock.date(file.mtime).unwrap_or_default().into(),
        ];
        fitted_row(cells, &columns)
    });
    let mut block = Block::bordered().title(format!(" Log files ({}) ", files.len()));
    if !is_profiling {
        let note = " no profiler runs available, see rest.profiling.enabled ";
        block = block.title_bottom(note.fg(MUTED));
    }
    let table = Table::new(rows, widths)
        .header(Row::new(["NAME", "SIZE", "MODIFIED", ""]).bold())
        .block(block)
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED));
    frame.render_stateful_widget(table, area, selection);
    super::record_rows(area, selection, files.len());
}

/// The latest runs; the results are HTML files, which the Web Dashboard downloads.
fn render_profiles(frame: &mut Frame, area: Rect, profiles: &[Profile]) {
    let widths = [
        Constraint::Fill(1),
        Constraint::Length(10),
        Constraint::Length(9),
        Constraint::Length(8),
        Constraint::Length(12),
    ];
    let columns = column_widths(area, &widths);
    let rows = profiles.iter().map(|profile| {
        let result = profile.output_file.as_deref();
        let result = result.or(profile.message.as_deref()).unwrap_or("-");
        let cells: [Span; 5] = [
            result.into(),
            profile.status.as_str().into(),
            profile.mode.as_str().into(),
            format!("{}s", profile.duration).into(),
            format_ago(profile.trigger_time).into(),
        ];
        fitted_row(cells, &columns)
    });
    let table = Table::new(rows, widths)
        .header(Row::new(["RESULT", "STATUS", "MODE", "DURATION", "STARTED"]).bold())
        .block(Block::bordered().title(format!(" Profiler runs ({}) ", profiles.len())));
    frame.render_widget(table, area);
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
