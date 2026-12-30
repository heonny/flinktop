use std::collections::BTreeMap;

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph};

use super::flamegraph;
use super::hits::Hit;
use super::metrics::{self, Filter};
use super::{
    MUTED, backpressure_style, busy_style, clamp_scroll, drilldown, ellipsize, format_ago,
    format_bytes, format_count, format_duration, format_rate, panel_tabs, ratio_span, state_style,
    vertex_label,
};
use super::{Scroll, clock::Clock};
use crate::api::{FlameMode, JobDetail, LoadedPanel, PanelData, PanelTab, Vertex, VertexTab};
use crate::history::MetricHistory;

/// The tallest of the three columns, measured on the lines actually built so a field
/// added later is scrolled to rather than clipped.
fn content_rows(detail: &JobDetail, vertex: &Vertex) -> u16 {
    let rows = detail
        .operator_tree(vertex)
        .len()
        .max(lifecycle_fields(detail, vertex, (Clock::default(), 0)).len())
        .max(traffic_fields(vertex).len());
    u16::try_from(rows).unwrap_or(u16::MAX)
}

/// What the panel under the vertex table shows, apart from the vertex.
#[derive(Clone, Copy)]
pub struct PanelView<'a> {
    pub tab: VertexTab,
    pub filter: Filter<'a>,
    pub history: &'a MetricHistory,
    pub flame_mode: FlameMode,
    pub clock: Clock,
}

/// The panel under the vertex table: the selected vertex in the tab chosen with `[` and
/// `]`. `panel` is what the poller loaded for a tab other than Detail.
pub fn render_panel(
    frame: &mut Frame,
    area: Rect,
    detail: &JobDetail,
    vertex: Option<&Vertex>,
    view: PanelView,
    panel: Option<&LoadedPanel>,
    scroll: &mut Scroll,
) {
    let Some(vertex) = vertex else {
        frame.render_widget(Block::bordered(), area);
        return;
    };
    let title = tab_bar(detail, vertex, view.tab, area);
    let block = Block::bordered().title(title);
    let wanted = match view.tab {
        VertexTab::Detail => {
            render_detail(frame, area, block, (detail, vertex, view.clock), scroll);
            return;
        }
        VertexTab::Metrics => PanelTab::Metrics(view.filter.applied.clone()),
        VertexTab::FlameGraph => PanelTab::FlameGraph(view.flame_mode),
        tab => PanelTab::Vertex(tab),
    };
    // While a new filter loads, what is being typed must stay visible.
    let waiting = match view.tab {
        VertexTab::Metrics => block
            .clone()
            .title_bottom(metrics::filter_note(view.filter, Some(area))),
        _ => block.clone(),
    };
    let wanted = (vertex.id.as_str(), &wanted);
    match drilldown::loaded_data(frame, area, &waiting, wanted, panel) {
        None => {}
        Some(PanelData::Metrics(data)) => {
            let context = (view.filter, view.history);
            metrics::render(frame, area, block, data, context, scroll);
        }
        Some(PanelData::FlameGraph(graph)) => {
            flamegraph::render(frame, area, block, (graph, view.flame_mode), scroll);
        }
        Some(data) => drilldown::render(frame, area, block, data, scroll),
    }
}

/// All tabs need 107 columns. On less, the first ones give way so that the selected one
/// stays in view.
fn tab_bar<'a>(detail: &JobDetail, vertex: &Vertex, selected: VertexTab, area: Rect) -> Line<'a> {
    let width = usize::from(area.width.saturating_sub(2));
    let number = format!(" #{} ", vertex_label(detail, &vertex.id));
    let tabs = VertexTab::ALL.map(|tab| (tab.title(), tab == selected, Hit::VertexTab(tab)));
    let first = first_tab(&tabs, width.saturating_sub(number.len()));
    let prefix = if first > 0 {
        format!("{number}… ")
    } else {
        number
    };
    panel_tabs(area, prefix, &tabs[first..])
}

fn first_tab(tabs: &[(&'static str, bool, Hit)], width: usize) -> usize {
    const MORE: usize = 2;
    let selected = tabs.iter().position(|tab| tab.1).unwrap_or(0);
    let needed = |first: usize| -> usize {
        let titles = tabs[first..=selected].iter();
        let more = if first > 0 { MORE } else { 0 };
        titles.map(|(title, ..)| title.len() + 1).sum::<usize>() + more
    };
    (0..selected)
        .find(|first| needed(*first) <= width)
        .unwrap_or(selected)
}

/// The selected vertex as the Web Dashboard's vertex Detail tab shows it: operator tree
/// and two columns of fields, side by side so the table above keeps its height. Lines are
/// not wrapped; tree lines end in "…" when cut. Rows that do not fit scroll together.
fn render_detail(
    frame: &mut Frame,
    area: Rect,
    mut block: Block,
    (detail, vertex, clock): (&JobDetail, &Vertex, Clock),
    scroll: &mut Scroll,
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
    let offset = (scroll.top, 0);
    frame.render_widget(Paragraph::new(tree).scroll(offset), tree_area);
    frame.render_widget(
        Paragraph::new(lifecycle_fields(detail, vertex, (clock, left.width.into()))).scroll(offset),
        left,
    );
    frame.render_widget(Paragraph::new(traffic_fields(vertex)).scroll(offset), right);
}

/// The Detail tab alone, for a page with no room or keys for the other tabs.
pub fn render_summary(
    frame: &mut Frame,
    area: Rect,
    title: Line,
    vertex: (&JobDetail, &Vertex, Clock),
    scroll: &mut Scroll,
) {
    render_detail(frame, area, Block::bordered().title(title), vertex, scroll);
}

/// One line for each input: a list in one line is cut off after the first or second.
fn input_fields<'a>(detail: &JobDetail, vertex: &Vertex) -> Vec<Line<'a>> {
    let inputs = detail.inputs_of(&vertex.id);
    if inputs.is_empty() {
        return vec![field("Inputs", "none (source)")];
    }
    let text = |input: &crate::api::PlanInput| {
        let number = vertex_label(detail, &input.id);
        format!("#{number} {}", input.ship_strategy)
    };
    let labels = std::iter::once("Inputs").chain(std::iter::repeat(""));
    let fields = labels
        .zip(inputs)
        .map(|(label, input)| field(label, text(input)));
    fields.collect()
}

pub fn tasks_text(counts: &BTreeMap<String, u32>) -> String {
    let states: Vec<String> = counts
        .iter()
        .filter(|(_, count)| **count > 0)
        .map(|(state, count)| format!("{state} {count}"))
        .collect();
    states.join(", ")
}

const FIELD_LABEL: usize = 18;

fn field<'a>(label: &'a str, value: impl Into<Span<'a>>) -> Line<'a> {
    Line::from(vec![format!("{label:<18}").fg(MUTED), value.into()])
}

fn lifecycle_fields<'a>(
    detail: &'a JobDetail,
    vertex: &'a Vertex,
    (clock, width): (Clock, usize),
) -> Vec<Line<'a>> {
    // A date cut in the middle would be worse than none.
    let time = |at| {
        let ago = format_ago(at);
        let date = clock.after_comma(at);
        if FIELD_LABEL + ago.len() + date.len() <= width {
            ago + &date
        } else {
            ago
        }
    };
    let end = if vertex.end_time > 0 {
        time(vertex.end_time)
    } else {
        "-".to_owned()
    };
    let mut fields = vec![
        field(
            "State",
            Span::styled(vertex.status.as_str(), state_style(&vertex.status)),
        ),
        field("Parallelism", vertex.parallelism.to_string()),
        field("Max Parallelism", vertex.max_parallelism.to_string()),
        field("Start Time", time(vertex.start_time)),
        field("End Time", end),
        field("Duration", format_duration(vertex.duration)),
    ];
    fields.extend(input_fields(detail, vertex));
    fields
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_selected_tab_in_view_on_a_narrow_terminal() {
        let first = |selected: VertexTab, width| {
            let tabs =
                VertexTab::ALL.map(|tab| (tab.title(), tab == selected, Hit::VertexTab(tab)));
            first_tab(&tabs, width)
        };

        assert_eq!(first(VertexTab::Detail, 74), 0);
        assert_eq!(first(VertexTab::FlameGraph, 200), 0);
        assert_eq!(first(VertexTab::FlameGraph, 74), 4);
        assert_eq!(first(VertexTab::FlameGraph, 3), 9);
    }
}
