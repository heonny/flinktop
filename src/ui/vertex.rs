use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph};

use super::{
    backpressure_style, busy_style, ellipsize, format_ago, format_bytes, format_count,
    format_duration, format_rate, ratio_span, state_style, vertex_label,
};
use crate::api::{JobDetail, Vertex};

/// The tallest of the three columns, measured on the lines actually built so a field
/// added later is scrolled to rather than clipped.
fn content_rows(detail: &JobDetail, vertex: &Vertex) -> u16 {
    let rows = detail
        .operator_tree(vertex)
        .len()
        .max(lifecycle_fields(detail, vertex).len())
        .max(traffic_fields(vertex).len());
    u16::try_from(rows).unwrap_or(u16::MAX)
}

/// Height that shows the whole panel for `vertex` without scrolling.
pub fn panel_height(detail: &JobDetail, vertex: Option<&Vertex>) -> u16 {
    vertex
        .map_or(0, |v| content_rows(detail, v))
        .saturating_add(2)
}

/// The selected vertex as the Web Dashboard's vertex Detail tab shows it: operator tree
/// and two columns of fields, side by side so the table above keeps its height. Lines are
/// not wrapped; tree lines end in "…" when cut. Rows that do not fit scroll together, and
/// `scroll` is clamped here so repeated PageDown presses cannot run past the end.
pub fn render_panel(
    frame: &mut Frame,
    area: Rect,
    detail: &JobDetail,
    vertex: Option<&Vertex>,
    scroll: &mut u16,
) {
    let Some(vertex) = vertex else {
        frame.render_widget(Block::bordered(), area);
        return;
    };
    let rows = content_rows(detail, vertex);
    let visible = area.height.saturating_sub(2);
    let max_scroll = rows.saturating_sub(visible);
    *scroll = (*scroll).min(max_scroll);

    let mut title = format!(" #{} ", vertex_label(detail, &vertex.id));
    if max_scroll > 0 {
        let last = (*scroll + visible).min(rows);
        title.push_str(&format!(
            "lines {}-{last} of {rows}, PgUp/PgDn ",
            *scroll + 1
        ));
    }
    let block = Block::bordered().title(title);
    let inner = block.inner(area);
    frame.render_widget(block, area);

    let [tree_area, left, right] = Layout::horizontal([Constraint::Fill(1); 3])
        .spacing(2)
        .areas(inner);
    let tree: Vec<Line> = detail
        .operator_tree(vertex)
        .into_iter()
        .map(|line| Line::from(ellipsize(Span::raw(line), usize::from(tree_area.width))))
        .collect();
    let offset = (*scroll, 0);
    frame.render_widget(Paragraph::new(tree).scroll(offset), tree_area);
    frame.render_widget(
        Paragraph::new(lifecycle_fields(detail, vertex)).scroll(offset),
        left,
    );
    frame.render_widget(Paragraph::new(traffic_fields(vertex)).scroll(offset), right);
}

fn inputs_text(detail: &JobDetail, vertex: &Vertex) -> String {
    let inputs: Vec<String> = detail
        .inputs_of(&vertex.id)
        .iter()
        .map(|input| {
            format!(
                "#{} {}",
                vertex_label(detail, &input.id),
                input.ship_strategy
            )
        })
        .collect();
    if inputs.is_empty() {
        "none (source)".to_owned()
    } else {
        inputs.join(", ")
    }
}

fn tasks_text(vertex: &Vertex) -> String {
    let states: Vec<String> = vertex
        .tasks
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(state, count)| format!("{state} {count}"))
        .collect();
    states.join(", ")
}

fn field<'a>(label: &'a str, value: impl Into<Span<'a>>) -> Line<'a> {
    Line::from(vec![format!("{label:<18}").dark_gray(), value.into()])
}

fn lifecycle_fields<'a>(detail: &'a JobDetail, vertex: &'a Vertex) -> Vec<Line<'a>> {
    let end = if vertex.end_time > 0 {
        format_ago(vertex.end_time)
    } else {
        "-".to_owned()
    };
    vec![
        field(
            "State",
            Span::styled(vertex.status.as_str(), state_style(&vertex.status)),
        ),
        field("Parallelism", vertex.parallelism.to_string()),
        field("Max Parallelism", vertex.max_parallelism.to_string()),
        field("Start Time", format_ago(vertex.start_time)),
        field("End Time", end),
        field("Duration", format_duration(vertex.duration)),
        field("Inputs", inputs_text(detail, vertex)),
    ]
}

fn traffic_fields(vertex: &Vertex) -> Vec<Line<'_>> {
    let totals = &vertex.metrics;
    let load = vertex.load.as_ref();
    vec![
        field("Tasks", tasks_text(vertex)),
        field("Records Sent", format_count(totals.write_records)),
        field("Records Received", format_count(totals.read_records)),
        field("Bytes Sent", format_bytes(totals.write_bytes)),
        field("Bytes Received", format_bytes(totals.read_bytes)),
        Line::from(vec![
            format!("{:<18}", "Busy / BP").dark_gray(),
            ratio_span(load.and_then(|l| l.busy_ratio), busy_style),
            " / ".dark_gray(),
            ratio_span(load.and_then(|l| l.backpressured_ratio), backpressure_style),
        ]),
        field(
            "Records In / Out",
            format!(
                "{}/s / {}/s",
                format_rate(load.and_then(|l| l.records_in_per_sec)),
                format_rate(load.and_then(|l| l.records_out_per_sec))
            ),
        ),
    ]
}
