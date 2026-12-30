//! The job graph as cards: one for each vertex, a stage of the flow in each column, with
//! lines that say how the records are distributed. Under it the selected vertex in
//! detail, and a map of the whole graph.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Paragraph, Widget};
use unicode_width::UnicodeWidthStr;

use super::layout::{Dag, Link, Slot};
use crate::api::{JobDetail, Vertex};
use crate::diagnosis::Diagnosis;
use crate::ui::{
    MUTED, Scroll, abbreviate_ship_strategy, backpressure_style, busy_style, clock::Clock,
    diagnosis as findings, ellipsize, ratio_span, state_style, vertex, waiting_style,
};

const CARD_WIDTH: usize = 24;
const CARD_HEIGHT: usize = 4;
/// A card and the empty line under it.
const ROW_PITCH: usize = 5;

// The line of a slot that each kind of line runs on. They differ so that what leaves a
// card is never drawn as one with what enters the card next to it. A passing line has
// one line for both; `turns` keeps those apart.
const PASS_LINE: usize = 0;
const OUT_LINE: usize = 1;
const IN_LINE: usize = 2;

/// Enough for one card and its frame; on less the list is drawn.
pub const MIN_SIZE: (u16, u16) = (CARD_WIDTH as u16 + 2, 14);

/// From this width on the map has room next to the detail, whose three columns need
/// about 25 cells each to show their values whole.
const MAP_FROM_WIDTH: u16 = 100;

const UP: u8 = 1;
const DOWN: u8 = 2;
const LEFT: u8 = 4;
const RIGHT: u8 = 8;

/// Everything between the cards, in cells from the top left of the whole graph.
#[derive(Default)]
struct Picture {
    /// The left edge of each stage.
    stage_x: Vec<usize>,
    /// By row, then column: the directions in which the line goes on from that cell.
    lines: BTreeMap<(usize, usize), u8>,
    /// Ship strategies and arrow heads, by row and first column.
    texts: BTreeMap<(usize, usize), String>,
    width: usize,
    height: usize,
}

impl Picture {
    fn horizontal(&mut self, columns: (usize, usize), row: usize, goes_on: (bool, bool)) {
        let (first, last) = columns;
        for column in first..=last {
            let left = if column > first || goes_on.0 { LEFT } else { 0 };
            let right = if column < last || goes_on.1 { RIGHT } else { 0 };
            *self.lines.entry((row, column)).or_default() |= left | right;
        }
    }

    fn vertical(&mut self, column: usize, rows: (usize, usize)) {
        let (first, last) = (rows.0.min(rows.1), rows.0.max(rows.1));
        for row in first..=last {
            let up = if row > first { UP } else { 0 };
            let down = if row < last { DOWN } else { 0 };
            *self.lines.entry((row, column)).or_default() |= up | down;
        }
    }

    /// `strategy` names how the records of the first vertex reach the second.
    fn new(dag: &Dag, strategy: impl Fn(usize, usize) -> String) -> Self {
        let mut picture = Self::default();
        let mut x = 0;
        for (stage, slots) in dag.stages.iter().enumerate() {
            picture.stage_x.push(x);
            for (row, slot) in slots.iter().enumerate() {
                if matches!(slot, Slot::Pass(_)) {
                    let columns = (x, x + CARD_WIDTH - 1);
                    picture.horizontal(columns, row * ROW_PITCH + PASS_LINE, (true, true));
                }
            }
            let Some(next) = dag.stages.get(stage + 1) else {
                break;
            };
            let links: Vec<Route> = dag
                .links
                .iter()
                .filter(|link| link.stage == stage)
                .map(|link| Route::of(link, slots, next))
                .collect();
            x = picture.connect(x + CARD_WIDTH, &links, &strategy);
        }
        picture.width = x + CARD_WIDTH;
        picture.height = (dag.rows() * ROW_PITCH).saturating_sub(ROW_PITCH - CARD_HEIGHT);
        picture
    }

    /// Draws the lines between two stages from column `start` on and returns the column
    /// where the next stage begins. Each slot whose lines turn has a column of its own
    /// for that, in the order of `turns`.
    fn connect(
        &mut self,
        start: usize,
        routes: &[Route],
        strategy: impl Fn(usize, usize) -> String,
    ) -> usize {
        let turning = turns(routes);
        let mut labels: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for route in routes {
            if let Some(vertex) = route.into {
                let names = labels.entry(route.to_y).or_default();
                let name = strategy(route.source, vertex);
                if !name.is_empty() && !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        let labels: BTreeMap<usize, String> = labels
            .into_iter()
            .map(|(row, names)| (row, names.join("/")))
            .collect();
        let label_width = labels.values().map(|label| label.width()).max();
        // A space on each side of the label, then the arrow head.
        let label_room = label_width.map_or(0, |width| width + 3);
        let end = start + 1 + 2 * turning.len() + label_room.max(2);
        let arrow = end - 1;
        for route in routes {
            let last = if route.into.is_some() {
                arrow - 1
            } else {
                arrow
            };
            if route.from_y == route.to_y {
                self.horizontal((start, last), route.from_y, (true, true));
                continue;
            }
            let turn = turning.iter().position(|y| *y == route.from_y);
            let column = start + 1 + 2 * turn.unwrap_or(0);
            self.horizontal((start, column), route.from_y, (true, false));
            self.vertical(column, (route.from_y, route.to_y));
            self.horizontal((column, last), route.to_y, (false, true));
        }
        for (row, label) in labels {
            self.texts.insert((row, arrow), "▶".to_owned());
            if !label.is_empty() {
                let column = arrow - label.width() - 2;
                self.texts.insert((row, column), format!(" {label} "));
            }
        }
        end
    }
}

/// The lines from which a route turns, in the order of their columns from the left.
///
/// A passing line that turns leaves on the line on which another route can arrive, to
/// pass on in the next stage. Drawn over each other the two would read as one, so the one
/// that arrives turns further right. Such pairs form chains that end: `Dag` orders the
/// passing lines of a stage as what feeds them, so a chain leads only up or only down.
fn turns(routes: &[Route]) -> Vec<usize> {
    let turning: BTreeSet<usize> = routes
        .iter()
        .filter(|route| route.from_y != route.to_y)
        .map(|route| route.from_y)
        .collect();
    // By the line a route turns from: the line whose column must be left of its own.
    let left_of: BTreeMap<usize, usize> = routes
        .iter()
        .filter(|route| route.into.is_none() && turning.contains(&route.to_y))
        .filter(|route| route.from_y != route.to_y)
        .map(|route| (route.from_y, route.to_y))
        .collect();
    let depth = |y: &usize| {
        let chain = std::iter::successors(Some(y), |y| left_of.get(*y));
        // Bounded, should the order of the stages ever allow a circle.
        chain.take(turning.len()).count()
    };
    let mut ordered: Vec<usize> = turning.iter().copied().collect();
    ordered.sort_by_key(depth);
    ordered
}

/// A link in cells.
struct Route {
    from_y: usize,
    to_y: usize,
    /// The vertex whose output this is.
    source: usize,
    /// The vertex it ends at, unless it passes on.
    into: Option<usize>,
}

impl Route {
    fn of(link: &Link, slots: &[Slot], next: &[Slot]) -> Self {
        let (from, to) = (slots[link.from_row], next[link.to_row]);
        let (source, from_line) = match from {
            Slot::Vertex(vertex) => (vertex, OUT_LINE),
            Slot::Pass(vertex) => (vertex, PASS_LINE),
        };
        let (into, to_line) = match (from, to) {
            (_, Slot::Pass(_)) => (None, PASS_LINE),
            // Straight on from the card next to it.
            (Slot::Vertex(_), Slot::Vertex(vertex)) if link.from_row == link.to_row => {
                (Some(vertex), OUT_LINE)
            }
            (_, Slot::Vertex(vertex)) => (Some(vertex), IN_LINE),
        };
        Self {
            from_y: link.from_row * ROW_PITCH + from_line,
            to_y: link.to_row * ROW_PITCH + to_line,
            source,
            into,
        }
    }
}

fn line_symbol(directions: u8) -> &'static str {
    match directions {
        d if d == UP | DOWN | LEFT | RIGHT => "┼",
        d if d == UP | DOWN | RIGHT => "├",
        d if d == UP | DOWN | LEFT => "┤",
        d if d == DOWN | LEFT | RIGHT => "┬",
        d if d == UP | LEFT | RIGHT => "┴",
        d if d == DOWN | RIGHT => "┌",
        d if d == DOWN | LEFT => "┐",
        d if d == UP | RIGHT => "└",
        d if d == UP | LEFT => "┘",
        d if d & (UP | DOWN) != 0 => "│",
        _ => "─",
    }
}

/// The part of the graph that is on screen: `origin` is its top left cell.
struct Window<'a> {
    buffer: &'a mut Buffer,
    area: Rect,
    origin: (usize, usize),
}

impl Window<'_> {
    fn position(&self, x: usize, y: usize) -> Option<(u16, u16)> {
        let column = u16::try_from(x.checked_sub(self.origin.0)?).ok()?;
        let row = u16::try_from(y.checked_sub(self.origin.1)?).ok()?;
        (column < self.area.width && row < self.area.height)
            .then(|| (self.area.x + column, self.area.y + row))
    }

    fn put(&mut self, x: usize, y: usize, text: &str, style: Style) {
        // Lines, arrows and ship strategies are all one cell wide per character.
        for (offset, ch) in text.chars().enumerate() {
            if let Some(position) = self.position(x + offset, y) {
                self.buffer[position].set_char(ch).set_style(style);
            }
        }
    }

    /// Copies what a widget drew, cut off at the edges.
    fn paste(&mut self, x: usize, y: usize, drawn: &Buffer) {
        for row in 0..drawn.area.height {
            for column in 0..drawn.area.width {
                let (at_x, at_y) = (x + usize::from(column), y + usize::from(row));
                let Some(position) = self.position(at_x, at_y) else {
                    continue;
                };
                let cell = &drawn[(column, row)];
                let is_cut = cell.symbol().width() > 1 && self.position(at_x + 1, at_y).is_none();
                if is_cut {
                    // Half a wide character would cover the frame next to it.
                    self.buffer[position].set_char(' ').set_style(cell.style());
                } else {
                    self.buffer[position] = cell.clone();
                }
            }
        }
    }

    fn columns(&self) -> Range<usize> {
        self.origin.0..self.origin.0 + usize::from(self.area.width)
    }

    fn rows(&self) -> Range<usize> {
        self.origin.1..self.origin.1 + usize::from(self.area.height)
    }
}

fn overlaps(shown: &Range<usize>, start: usize, length: usize) -> bool {
    start < shown.end && start + length > shown.start
}

/// The origin that keeps `start..start + length` in sight, moved as little as possible
/// and never past the end.
fn follow(origin: usize, (start, length): (usize, usize), visible: usize, total: usize) -> usize {
    let origin = if start < origin {
        start
    } else if start + length > origin + visible {
        (start + length).saturating_sub(visible).min(start)
    } else {
        origin
    };
    origin.min(total.saturating_sub(visible))
}

/// The color of a vertex that needs a look: the cause of a bottleneck as in the vertex
/// table, a vertex that waits for it, or a state other than running.
fn concern(vertex: &Vertex, number: usize, diagnosis: Option<&Diagnosis>) -> Option<Style> {
    if let Some(finding) = diagnosis.and_then(|d| d.bottleneck_at(number)) {
        return Some(findings::severity_style(finding.severity()));
    }
    if diagnosis.is_some_and(|d| d.is_waiting(number)) {
        return Some(waiting_style(0.0));
    }
    (vertex.status != "RUNNING").then(|| state_style(&vertex.status))
}

fn card<'a>(
    vertex: &'a Vertex,
    number: usize,
    diagnosis: Option<&Diagnosis>,
    is_selected: bool,
) -> Paragraph<'a> {
    let name = Span::raw(format!(" #{number} {} ", vertex.name));
    let mut title = ellipsize(name, CARD_WIDTH - 2);
    let mut block = Block::bordered();
    let concern = concern(vertex, number, diagnosis);
    block = if is_selected {
        title = title.reversed();
        let style = concern.unwrap_or_default().bold();
        block.border_type(BorderType::Thick).border_style(style)
    } else {
        block.border_style(concern.unwrap_or(Style::new().fg(MUTED)))
    };
    let parallelism = format!("x{}", vertex.parallelism);
    let gap = (CARD_WIDTH - 2).saturating_sub(vertex.status.width() + parallelism.width());
    let load = vertex.load.as_ref();
    let backpressure_style = if diagnosis.is_some_and(|d| d.is_waiting(number)) {
        waiting_style
    } else {
        backpressure_style
    };
    let lines = vec![
        Line::from(vec![
            Span::styled(vertex.status.as_str(), state_style(&vertex.status)),
            Span::raw(" ".repeat(gap)),
            Span::raw(parallelism),
        ]),
        Line::from(vec![
            "busy ".fg(MUTED),
            ratio_span(load.and_then(|l| l.busy_ratio), busy_style),
            "  bp ".fg(MUTED),
            ratio_span(load.and_then(|l| l.backpressured_ratio), backpressure_style),
        ]),
    ];
    Paragraph::new(lines).block(block.title(title))
}

type Job<'a> = (&'a JobDetail, Option<&'a Diagnosis>);

pub fn render(
    frame: &mut Frame,
    area: Rect,
    title: Line<'static>,
    (detail, diagnosis): Job,
    (clock, selected): (Clock, Option<usize>),
    (origin, scroll): (&mut (usize, usize), &mut Scroll),
) {
    let dag = super::dag(detail);
    let picture = Picture::new(&dag, |from, to| {
        let mut strategies: Vec<&str> = detail
            .inputs_of(&detail.vertices[to].id)
            .iter()
            .filter(|input| input.id == detail.vertices[from].id)
            .map(|input| abbreviate_ship_strategy(&input.ship_strategy))
            .collect();
        strategies.dedup();
        strategies.join("/")
    });
    let place = selected.and_then(|vertex| dag.place(vertex));

    let under = Constraint::Length(10.min(area.height / 2));
    let [graph_area, under_area] = Layout::vertical([Constraint::Fill(1), under]).areas(area);
    let mut block = Block::bordered().title(title);
    let inner = block.inner(graph_area);
    let visible = (usize::from(inner.width), usize::from(inner.height));
    if let Some((stage, row)) = place {
        let card_x = (picture.stage_x[stage], CARD_WIDTH);
        let card_y = (row * ROW_PITCH, CARD_HEIGHT);
        origin.0 = follow(origin.0, card_x, visible.0, picture.width);
        origin.1 = follow(origin.1, card_y, visible.1, picture.height);
    }
    let mut window = Window {
        buffer: frame.buffer_mut(),
        area: inner,
        origin: *origin,
    };
    let shown_stages: Vec<usize> = (0..dag.stages.len())
        .filter(|stage| overlaps(&window.columns(), picture.stage_x[*stage], CARD_WIDTH))
        .collect();
    let shown_rows: Vec<usize> = (0..dag.rows())
        .filter(|row| overlaps(&window.rows(), row * ROW_PITCH, CARD_HEIGHT))
        .collect();

    for ((y, x), directions) in &picture.lines {
        window.put(*x, *y, line_symbol(*directions), Style::new().fg(MUTED));
    }
    for ((y, x), text) in &picture.texts {
        window.put(*x, *y, text, Style::new());
    }
    let card_area = Rect::new(0, 0, CARD_WIDTH as u16, CARD_HEIGHT as u16);
    for stage in &shown_stages {
        for row in &shown_rows {
            let Some(Slot::Vertex(index)) = dag.stages[*stage].get(*row) else {
                continue;
            };
            let mut drawn = Buffer::empty(card_area);
            let is_selected = selected == Some(*index);
            card(&detail.vertices[*index], index + 1, diagnosis, is_selected)
                .render(card_area, &mut drawn);
            window.paste(picture.stage_x[*stage], row * ROW_PITCH, &drawn);
        }
    }
    if let (Some(first), Some(last)) = (shown_stages.first(), shown_stages.last())
        && shown_stages.len() < dag.stages.len()
    {
        let stages = dag.stages.len();
        let note = format!(" stages {}-{} of {stages} ", first + 1, last + 1);
        block = block.title_bottom(Line::from(note).right_aligned());
    }
    frame.render_widget(block, graph_area);

    let map_width = (2 * dag.stages.len() + 4).clamp(24, usize::from(area.width / 3).max(24));
    let map_width = if area.width >= MAP_FROM_WIDTH {
        map_width as u16
    } else {
        0
    };
    let [detail_area, map_area] =
        Layout::horizontal([Constraint::Fill(1), Constraint::Length(map_width)]).areas(under_area);
    match selected.and_then(|index| Some((index + 1, detail.vertices.get(index)?))) {
        Some((number, vertex)) => {
            let title = Line::from(vec![
                format!(" #{number} {} ", vertex.name).into(),
                "enter for its subtasks, metrics and more ".fg(MUTED),
            ]);
            vertex::render_summary(frame, detail_area, title, (detail, vertex, clock), scroll);
        }
        None => frame.render_widget(Block::bordered(), detail_area),
    }
    if map_width > 0 {
        let map = Map {
            dag: &dag,
            place,
            shown: (&shown_stages, &shown_rows),
        };
        map.render(frame, map_area, (detail, diagnosis));
    }
}

/// The whole graph in little: a dot for each vertex in the color of its card. Bars along
/// the top and the left mark the stages and rows that the cards above show.
struct Map<'a> {
    dag: &'a Dag,
    /// Stage and row of the selected vertex.
    place: Option<(usize, usize)>,
    shown: (&'a [usize], &'a [usize]),
}

impl Map<'_> {
    fn dots(&self, (detail, diagnosis): Job) -> Vec<Line<'static>> {
        let dot = |stage: usize, row: usize| match self.dag.stages[stage].get(row) {
            Some(Slot::Vertex(index)) => {
                let vertex = &detail.vertices[*index];
                let style = concern(vertex, index + 1, diagnosis)
                    .unwrap_or_else(|| state_style(&vertex.status));
                if self.place == Some((stage, row)) {
                    Span::styled("●", style.add_modifier(Modifier::REVERSED))
                } else {
                    Span::styled("●", style)
                }
            }
            Some(Slot::Pass(_)) => "─".fg(MUTED),
            None => Span::raw(" "),
        };
        let stages = 0..self.dag.stages.len();
        let line = |row| Line::from_iter(stages.clone().flat_map(|s| [dot(s, row), " ".into()]));
        (0..self.dag.rows()).map(line).collect()
    }

    fn render(&self, frame: &mut Frame, area: Rect, job: Job) {
        let mut title = " Map ".to_owned();
        if let Some((stage, _)) = self.place {
            title += &format!(" stage {} of {} ", stage + 1, self.dag.stages.len());
        }
        let block = Block::bordered().title(title);
        let inner = block.inner(area);
        frame.render_widget(block, area);
        let [top, rest] =
            Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(inner);
        let [_, top_bar] =
            Layout::horizontal([Constraint::Length(1), Constraint::Fill(1)]).areas(top);
        let [left_bar, dots] =
            Layout::horizontal([Constraint::Length(1), Constraint::Fill(1)]).areas(rest);

        // A graph larger than the map keeps the selected vertex in the middle.
        let (stage, row) = self.place.unwrap_or_default();
        let centered = |at: usize, visible: u16, total: usize| {
            let first = at.saturating_sub(usize::from(visible) / 2);
            let first = first.min(total.saturating_sub(usize::from(visible)));
            u16::try_from(first).unwrap_or(u16::MAX)
        };
        let across = centered(2 * stage, dots.width, 2 * self.dag.stages.len());
        let down = centered(row, dots.height, self.dag.rows());

        let (shown_stages, shown_rows) = self.shown;
        let mark = |is_shown: bool, mark: &'static str, blank: &'static str| {
            if is_shown { mark } else { blank }
        };
        let stages = 0..self.dag.stages.len();
        let stage_bar: String = stages
            .map(|stage| mark(shown_stages.contains(&stage), "━━", "  "))
            .collect();
        let row_bar: Vec<Line> = (0..self.dag.rows())
            .map(|row| Line::from(mark(shown_rows.contains(&row), "┃", " ")))
            .collect();
        frame.render_widget(Paragraph::new(stage_bar).scroll((0, across)), top_bar);
        frame.render_widget(Paragraph::new(row_bar).scroll((down, 0)), left_bar);
        frame.render_widget(Paragraph::new(self.dots(job)).scroll((down, across)), dots);
    }
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::style::Color;

    use super::*;
    use crate::api::{Plan, PlanInput, PlanNode, VertexLoad};

    /// Each vertex with the numbers of its inputs and how their records reach it.
    fn job(vertices: &[(&str, &[(usize, &str)])]) -> JobDetail {
        let id = |number: usize| format!("v{number}");
        let vertex = |(index, (name, _)): (usize, &(&str, _))| Vertex {
            id: id(index + 1),
            name: (*name).to_owned(),
            parallelism: 2,
            status: "RUNNING".into(),
            load: Some(VertexLoad {
                busy_ratio: Some(0.25),
                backpressured_ratio: Some(0.0),
                ..VertexLoad::default()
            }),
            ..Vertex::default()
        };
        let node = |(index, (_, inputs)): (usize, &(_, &[(usize, &str)]))| PlanNode {
            id: id(index + 1),
            inputs: inputs
                .iter()
                .map(|(number, strategy)| PlanInput {
                    id: id(*number),
                    ship_strategy: (*strategy).to_owned(),
                })
                .collect(),
            ..PlanNode::default()
        };
        JobDetail {
            vertices: vertices.iter().enumerate().map(vertex).collect(),
            plan: Plan {
                nodes: vertices.iter().enumerate().map(node).collect(),
            },
            ..JobDetail::default()
        }
    }

    fn draw(detail: &JobDetail, selected: usize, size: (u16, u16)) -> (Buffer, (usize, usize)) {
        let mut terminal = Terminal::new(TestBackend::new(size.0, size.1)).unwrap();
        let mut origin = (0, 0);
        terminal
            .draw(|frame| {
                render(
                    frame,
                    frame.area(),
                    Line::from(" Graph "),
                    (detail, None),
                    (Clock::default(), Some(selected)),
                    (&mut origin, &mut Scroll::default()),
                );
            })
            .unwrap();
        (terminal.backend().buffer().clone(), origin)
    }

    /// Without the frame of the page on the right.
    fn rows(buffer: &Buffer) -> Vec<String> {
        let row = |y| {
            let cells = (0..buffer.area.width - 1).map(|x| buffer[(x, y)].symbol());
            cells.collect::<String>().trim_end().to_owned()
        };
        (0..buffer.area.height).map(row).collect()
    }

    #[test]
    fn draws_a_card_for_each_vertex_and_names_the_ship_strategy() {
        let detail = job(&[("Source", &[]), ("Enrich", &[(1, "REBALANCE")])]);
        let (buffer, _) = draw(&detail, 1, (100, 30));
        let rows = rows(&buffer);
        assert_eq!(
            rows[1..5],
            [
                "│┌ #1 Source ───────────┐         ┏ #2 Enrich ━━━━━━━━━━━┓",
                "││RUNNING             x2│─ REBAL ▶┃RUNNING             x2┃",
                "││busy 25%  bp 0%       │         ┃busy 25%  bp 0%       ┃",
                "│└──────────────────────┘         ┗━━━━━━━━━━━━━━━━━━━━━━┛",
            ]
        );
        assert!(rows.iter().any(|row| row.contains("#2 Enrich enter for")));
    }

    #[test]
    fn leads_each_line_to_its_card_without_joining_others() {
        // The source feeds both branches and, past them, the sink.
        let detail = job(&[
            ("Source", &[]),
            ("Left", &[(1, "HASH")]),
            ("Right", &[(1, "REBALANCE")]),
            ("Sink", &[(2, "FORWARD"), (3, "HASH"), (1, "BROADCAST")]),
        ]);
        let (buffer, _) = draw(&detail, 0, (130, 30));
        assert_eq!(
            rows(&buffer)[1..12],
            [
                "│┏ #1 Source ━━━━━━━━━━━┓           ┌ #2 Left ─────────────┐                  ┌ #4 Sink ─────────────┐",
                "│┃RUNNING             x2┃─┬── HASH ▶│RUNNING             x2│──────────── FWD ▶│RUNNING             x2│",
                "│┃busy 25%  bp 0%       ┃ │         │busy 25%  bp 0%       │ ┌─┬─ HASH/BCAST ▶│busy 25%  bp 0%       │",
                "│┗━━━━━━━━━━━━━━━━━━━━━━┛ │         └──────────────────────┘ │ │              └──────────────────────┘",
                "│                         │                                  │ │",
                "│                         │         ┌ #3 Right ────────────┐ │ │",
                "│                         │         │RUNNING             x2│─┘ │",
                "│                         ├─ REBAL ▶│busy 25%  bp 0%       │   │",
                "│                         │         └──────────────────────┘   │",
                "│                         │                                    │",
                "│                         └────────────────────────────────────┘",
            ]
        );
    }

    #[test]
    fn keeps_passing_lines_apart_where_one_turns_and_another_arrives() {
        // The source feeds the sink past two stages, and the second vertex past one.
        let detail = job(&[
            ("One", &[]),
            ("Two", &[(1, "HASH")]),
            ("Three", &[(2, "HASH")]),
            ("Four", &[(1, "HASH"), (2, "HASH"), (3, "HASH")]),
        ]);
        let (buffer, _) = draw(&detail, 0, (130, 30));
        let rows = rows(&buffer);
        // Between the second and third stage, on the line both passing lines use.
        let shared: String = rows[6].chars().skip(59).take(8).collect();
        assert_eq!(shared, "─┐ └────", "{rows:#?}");
        assert_eq!(rows[1..3].concat().matches("HASH").count(), 3);
    }

    #[test]
    fn names_both_strategies_of_a_vertex_read_twice() {
        let detail = job(&[("Source", &[]), ("Join", &[(1, "HASH"), (1, "BROADCAST")])]);
        let (buffer, _) = draw(&detail, 0, (100, 30));
        assert!(rows(&buffer)[2].contains("─ HASH/BCAST ▶"));
    }

    #[test]
    fn colors_a_vertex_that_is_not_running() {
        let mut detail = job(&[("Source", &[]), ("Sink", &[(1, "HASH")])]);
        detail.vertices[0].status = "FAILED".into();
        let (buffer, _) = draw(&detail, 1, (100, 30));
        assert_eq!(buffer[(1, 1)].fg, Color::Red, "its frame");
        let dot = (0..buffer.area.width)
            .flat_map(|x| (0..buffer.area.height).map(move |y| (x, y)))
            .find(|position| buffer[*position].symbol() == "●");
        assert_eq!(buffer[dot.unwrap()].fg, Color::Red, "its dot on the map");
    }

    #[test]
    fn follows_the_selected_card_in_a_graph_wider_than_the_screen() {
        let names: Vec<String> = (1..=12).map(|n| format!("Step {n}")).collect();
        let inputs: Vec<Vec<(usize, &str)>> = (0..12)
            .map(|n| if n == 0 { vec![] } else { vec![(n, "HASH")] })
            .collect();
        let vertices: Vec<(&str, &[(usize, &str)])> = (0..12)
            .map(|n| (names[n].as_str(), inputs[n].as_slice()))
            .collect();
        let detail = job(&vertices);

        let (buffer, origin) = draw(&detail, 11, (100, 30));
        let rows = rows(&buffer);

        assert!(rows[1].contains("#12 Step 12"), "{rows:#?}");
        assert!(!rows[1].contains("#1 Step 1 "));
        assert!(origin.0 > 0);
        assert!(
            rows.iter().any(|row| row.contains("stages 9-12 of 12")),
            "{rows:#?}"
        );
        assert!(rows.iter().any(|row| row.contains("Map  stage 12 of 12")));
    }

    #[test]
    fn leaves_the_map_out_where_the_detail_needs_the_width() {
        let detail = job(&[("Source", &[]), ("Sink", &[(1, "HASH")])]);
        let has_map = |width| {
            let (buffer, _) = draw(&detail, 0, (width, 30));
            rows(&buffer).iter().any(|row| row.contains("┌ Map "))
        };
        assert!(has_map(100));
        assert!(!has_map(99));
    }

    #[test]
    fn draws_an_empty_page_for_a_job_without_vertices() {
        let (buffer, origin) = draw(&job(&[]), 0, (100, 30));
        assert!(rows(&buffer)[0].starts_with("┌ Graph "));
        assert_eq!(origin, (0, 0));
    }

    #[test]
    fn keeps_what_is_in_sight_and_stops_at_the_end() {
        assert_eq!(follow(0, (10, 5), 20, 100), 0);
        assert_eq!(follow(0, (30, 5), 20, 100), 15);
        assert_eq!(follow(40, (30, 5), 20, 100), 30);
        assert_eq!(follow(90, (95, 5), 20, 100), 80);
        assert_eq!(follow(0, (0, 30), 20, 100), 0, "wider than the screen");
        assert_eq!(follow(5, (0, 5), 20, 10), 0, "all of it fits");
    }
}
