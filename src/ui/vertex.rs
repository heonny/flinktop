use std::collections::BTreeMap;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};

use super::{
    MUTED, backpressure_style, busy_style, clamp_scroll, drilldown, ellipsize, format_ago,
    format_bytes, format_count, format_duration, format_rate, ratio_span, state_style,
    vertex_label,
};
use crate::api::{JobDetail, LoadedPanel, Vertex, VertexTab};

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

/// Height that shows the whole Detail tab for `vertex` without scrolling.
pub fn panel_height(detail: &JobDetail, vertex: Option<&Vertex>) -> u16 {
    vertex
        .map_or(0, |v| content_rows(detail, v))
        .saturating_add(2)
}

/// The panel under the vertex table: the selected vertex in the tab chosen with `[` and
/// `]`. `panel` is what the poller loaded for a tab other than Detail.
pub fn render_panel(
    frame: &mut Frame,
    area: Rect,
    detail: &JobDetail,
    vertex: Option<&Vertex>,
    tab: VertexTab,
    panel: Option<&LoadedPanel>,
    scroll: &mut u16,
) {
    let Some(vertex) = vertex else {
        frame.render_widget(Block::bordered(), area);
        return;
    };
    let block = Block::bordered().title(tab_bar(detail, vertex, tab));
    if tab == VertexTab::Detail {
        render_detail(frame, area, block, detail, vertex, scroll);
        return;
    }
    // The snapshot still carries the previous vertex or tab until the poller catches up.
    let loaded = panel.filter(|panel| panel.watch.tab == tab && panel.watch.vertex_id == vertex.id);
    match loaded.map(|panel| &panel.data) {
        None => frame.render_widget(Paragraph::new("Loading...").block(block), area),
        Some(Err(error)) => {
            let text = format!("Could not load {}: {error}", tab.title()).red();
            let message = Paragraph::new(text).wrap(Wrap { trim: true });
            frame.render_widget(message.block(block), area);
        }
        Some(Ok(data)) => drilldown::render(frame, area, block, data, scroll),
    }
}

fn tab_bar<'a>(detail: &JobDetail, vertex: &Vertex, selected: VertexTab) -> Line<'a> {
    let mut spans = vec![Span::raw(format!(
        " #{} ",
        vertex_label(detail, &vertex.id)
    ))];
    for tab in VertexTab::ALL {
        spans.push(if tab == selected {
            tab.title().reversed()
        } else {
            tab.title().fg(MUTED)
        });
        spans.push(Span::raw(" "));
    }
    Line::from(spans)
}

/// The selected vertex as the Web Dashboard's vertex Detail tab shows it: operator tree
/// and two columns of fields, side by side so the table above keeps its height. Lines are
/// not wrapped; tree lines end in "…" when cut. Rows that do not fit scroll together.
fn render_detail(
    frame: &mut Frame,
    area: Rect,
    mut block: Block,
    detail: &JobDetail,
    vertex: &Vertex,
    scroll: &mut u16,
) {
    let rows = content_rows(detail, vertex);
    if let Some(range) = clamp_scroll(scroll, rows, area.height.saturating_sub(2)) {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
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

pub fn tasks_text(counts: &BTreeMap<String, u32>) -> String {
    let states: Vec<String> = counts
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(state, count)| format!("{state} {count}"))
        .collect();
    states.join(", ")
}

fn field<'a>(label: &'a str, value: impl Into<Span<'a>>) -> Line<'a> {
    Line::from(vec![format!("{label:<18}").fg(MUTED), value.into()])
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
        field("Tasks", tasks_text(&vertex.tasks)),
        field("Records Sent", format_count(totals.write_records)),
        field("Records Received", format_count(totals.read_records)),
        field("Bytes Sent", format_bytes(totals.write_bytes)),
        field("Bytes Received", format_bytes(totals.read_bytes)),
        Line::from(vec![
            format!("{:<18}", "Busy / BP").fg(MUTED),
            ratio_span(load.and_then(|l| l.busy_ratio), busy_style),
            " / ".fg(MUTED),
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
