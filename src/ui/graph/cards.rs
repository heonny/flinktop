//! The job graph as cards: one for each vertex, a stage of the flow in each column, with
//! lines that say how the records are distributed. Under it the selected vertex in
//! detail, and a map of the whole graph.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::time::Duration;

use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Paragraph, Widget};
use unicode_width::UnicodeWidthStr;

use super::layout::{CARD_PITCH, Dag, Link, OUT_LINE, Slot};
use crate::api::{JobDetail, Vertex};
use crate::diagnosis::Diagnosis;
use crate::ui::hits::{self, Hit};
use crate::ui::{
    MUTED, Scroll, abbreviate_ship_strategy, backpressure_style, busy_style, clock::Clock,
    diagnosis as findings, ratio_span, state_style, vertex, waiting_style,
};

const CARD_WIDTH: usize = 24;
const CARD_HEIGHT: usize = 4;
/// The line of a card that lines enter on which do not come straight from the left. It
/// is not `OUT_LINE`, so that what leaves a card is never drawn as one with what enters
/// the card next to it. A passing line that turns has a line of its own, see `Dag`, and
/// one line for coming and going; `turns` keeps those apart.
const IN_LINE: usize = 2;
/// The cells that show that a line goes on in a stage off screen.
const GOES_ON: usize = 2;
/// What leads to the stage after the last whole one is drawn as far as the screen goes,
/// so that the room next to the cards is not empty, and its cards from so many cells on.
/// Less of a card would be bits of its frame.
const PEEK_FROM: usize = 3;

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
    /// By row, then column: the ways along which records pass that cell.
    legs: BTreeMap<(usize, usize), Vec<Leg>>,
    width: usize,
    height: usize,
}

/// The part of the way from a vertex to one that reads it which leads through a cell.
#[derive(Debug, Clone, Copy)]
struct Leg {
    /// A count that grows by one with each cell along the way.
    cells: usize,
    source: usize,
    /// The vertex this way ends at, once it has left the ways to the other vertices that
    /// read the same output.
    into: Option<usize>,
}

/// How hard records have it on their way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Heat {
    Calm,
    Warm,
    Hot,
}

impl Heat {
    /// From the color in which the vertex table writes a share of busy or back pressured
    /// time, so that the grading is in one place.
    fn of(style: Style) -> Self {
        match style.fg {
            Some(Color::Red) => Self::Hot,
            Some(Color::Yellow) => Self::Warm,
            _ => Self::Calm,
        }
    }

    /// The front of a piece is the bright one of the two, so that the eye follows it.
    fn color(self, is_front: bool) -> Color {
        match (self, is_front) {
            (Self::Calm, false) => Color::Green,
            (Self::Calm, true) => Color::LightGreen,
            (Self::Warm, false) => Color::Yellow,
            (Self::Warm, true) => Color::LightYellow,
            (Self::Hot, false) => Color::Red,
            (Self::Hot, true) => Color::LightRed,
        }
    }
}

/// How long the piece that shows the flow stays on a cell.
const FLOW_STEP: Duration = Duration::from_millis(200);
/// One piece in so many cells of a line. Few of them, as each is some cells to send
/// to the terminal at every step, which counts over a slow connection.
const FLOW_EVERY: usize = 12;
/// The cells of a piece. One alone was easy to miss on a line.
const FLOW_LENGTH: usize = 3;

impl Picture {
    /// The cells on which the flow shows after `elapsed`, each with the worst heat of the
    /// ways through it and whether it is the front of a piece. `heat` is `None` for a way
    /// on which nothing flows. All move at one speed: a piece would jump where a slower
    /// part of a line began.
    fn flow(
        &self,
        elapsed: Duration,
        heat: impl Fn(usize, Option<usize>) -> Option<Heat>,
    ) -> BTreeMap<(usize, usize), (Heat, bool)> {
        let step = (elapsed.as_millis() / FLOW_STEP.as_millis()) as usize;
        let mut shown = BTreeMap::new();
        for (cell, legs) in &self.legs {
            for leg in legs {
                let Some(heat) = heat(leg.source, leg.into) else {
                    continue;
                };
                // How far behind the front of its piece the cell is.
                let behind = (step + FLOW_EVERY - leg.cells % FLOW_EVERY) % FLOW_EVERY;
                if behind < FLOW_LENGTH {
                    let piece = (heat, behind == 0);
                    let worst = shown.entry(*cell).or_insert(piece);
                    *worst = piece.max(*worst);
                }
            }
        }
        shown
    }

    fn leg(&mut self, cell: (usize, usize), cells: usize, source: usize, into: Option<usize>) {
        let leg = Leg {
            cells,
            source,
            into,
        };
        self.legs.entry(cell).or_default().push(leg);
    }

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
        // By row of the stage: the cells a passing line has gone up and down so far.
        let mut detours: Vec<usize> = Vec::new();
        for (stage, slots) in dag.stages.iter().enumerate() {
            picture.stage_x.push(x);
            detours.resize(slots.len(), 0);
            for (row, slot) in slots.iter().enumerate() {
                let top = dag.top(stage, row);
                if let Slot::Pass(source) = slot {
                    picture.horizontal((x, x + CARD_WIDTH - 1), top, (true, true));
                    picture.height = picture.height.max(top + 1);
                    for column in x..x + CARD_WIDTH {
                        picture.leg((top, column), column + detours[row], *source, None);
                    }
                } else {
                    picture.height = picture.height.max(top + CARD_HEIGHT);
                }
            }
            if stage + 1 == dag.stages.len() {
                break;
            }
            let links: Vec<Route> = dag
                .links
                .iter()
                .filter(|link| link.stage == stage)
                .map(|link| Route::of(link, dag, detours[link.from_row]))
                .collect();
            x = picture.connect(x + CARD_WIDTH, &links, &strategy);
            detours.clear();
            detours.resize(dag.stages[stage + 1].len(), 0);
            for route in &links {
                detours[route.to_row] = route.detour + route.from_y.abs_diff(route.to_y);
            }
        }
        picture.width = x + CARD_WIDTH;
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
        // By the line they arrive on, then by the vertex they come from.
        let mut arriving: BTreeMap<usize, BTreeMap<usize, String>> = BTreeMap::new();
        for route in routes {
            if let Some(vertex) = route.into {
                let strategies = arriving.entry(route.to_y).or_default();
                strategies.insert(route.source, strategy(route.source, vertex));
            }
        }
        let labels: BTreeMap<usize, String> = arriving
            .into_iter()
            .map(|(row, strategies)| (row, label(&strategies)))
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
            // The flow goes on over the ship strategy and into the arrow head. Up to the
            // column where its output turns, a line is the way to all that read it.
            let source = route.source;
            let turn = turning.iter().position(|y| *y == route.from_y);
            let turn = turn.map(|turn| start + 1 + 2 * turn);
            let column = match turn {
                Some(column) if route.from_y != route.to_y => column,
                _ => {
                    self.horizontal((start, last), route.from_y, (true, true));
                    for x in start..=arrow {
                        let into = route.into.filter(|_| turn.is_none_or(|column| x > column));
                        self.leg((route.from_y, x), x + route.detour, source, into);
                    }
                    continue;
                }
            };
            self.horizontal((start, column), route.from_y, (true, false));
            self.vertical(column, (route.from_y, route.to_y));
            self.horizontal((column, last), route.to_y, (false, true));
            for x in start..=column {
                self.leg((route.from_y, x), x + route.detour, source, None);
            }
            let (first, end) = (route.from_y.min(route.to_y), route.from_y.max(route.to_y));
            for y in first..=end {
                if y != route.from_y {
                    let cells = column + route.detour + y.abs_diff(route.from_y);
                    self.leg((y, column), cells, source, None);
                }
            }
            let detour = route.detour + route.from_y.abs_diff(route.to_y);
            for x in column + 1..=arrow {
                self.leg((route.to_y, x), x + detour, source, route.into);
            }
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

/// What to write on a line into a card, given the ship strategy of each vertex whose
/// output arrives on it. Several are each named with their vertex as the vertex table
/// does: the lines have become one by then, and where another line crosses them only this
/// tells which vertices the card reads.
fn label(strategies: &BTreeMap<usize, String>) -> String {
    if strategies.len() < 2 {
        return strategies.values().next().cloned().unwrap_or_default();
    }
    let named: Vec<String> = strategies
        .iter()
        .map(|(vertex, name)| format!("#{} {name}", vertex + 1))
        .collect();
    named.join(", ")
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
    to_row: usize,
    /// The cells this output has gone up and down before, as a passing line.
    detour: usize,
}

impl Route {
    fn of(link: &Link, dag: &Dag, detour: usize) -> Self {
        let next = link.stage + 1;
        let source = match dag.stages[link.stage][link.from_row] {
            Slot::Vertex(vertex) | Slot::Pass(vertex) => vertex,
        };
        let from_y = dag.out_line(link.stage, link.from_row);
        let top = dag.top(next, link.to_row);
        let (into, to_y) = match dag.stages[next][link.to_row] {
            Slot::Pass(_) => (None, top),
            // Straight on from what is level with it.
            Slot::Vertex(vertex) if from_y == top + OUT_LINE => (Some(vertex), from_y),
            Slot::Vertex(vertex) => (Some(vertex), top + IN_LINE),
        };
        Self {
            from_y,
            to_y,
            source,
            into,
            to_row: link.to_row,
            detour,
        }
    }
}

/// The piece of a line on which the flow shows.
fn flow_symbol(directions: u8) -> &'static str {
    match directions {
        d if d == UP | DOWN | LEFT | RIGHT => "╋",
        d if d == UP | DOWN | RIGHT => "┣",
        d if d == UP | DOWN | LEFT => "┫",
        d if d == DOWN | LEFT | RIGHT => "┳",
        d if d == UP | LEFT | RIGHT => "┻",
        d if d == DOWN | RIGHT => "┏",
        d if d == DOWN | LEFT => "┓",
        d if d == UP | RIGHT => "┗",
        d if d == UP | LEFT => "┛",
        d if d & (UP | DOWN) != 0 => "┃",
        _ => "━",
    }
}

/// Round where a line turns, which the frame of a card never is.
fn line_symbol(directions: u8) -> &'static str {
    match directions {
        d if d == UP | DOWN | LEFT | RIGHT => "┼",
        d if d == UP | DOWN | RIGHT => "├",
        d if d == UP | DOWN | LEFT => "┤",
        d if d == DOWN | LEFT | RIGHT => "┬",
        d if d == UP | LEFT | RIGHT => "┴",
        d if d == DOWN | RIGHT => "╭",
        d if d == DOWN | LEFT => "╮",
        d if d == UP | RIGHT => "╰",
        d if d == UP | LEFT => "╯",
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

    fn restyle(&mut self, x: usize, y: usize, style: Style) {
        if let Some(position) = self.position(x, y) {
            self.buffer[position].set_style(style);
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

    fn rows(&self) -> Range<usize> {
        self.origin.1..self.origin.1 + usize::from(self.area.height)
    }
}

fn frame_dim(buffer: &mut Buffer, area: Rect, style: Style) {
    buffer.set_style(area, style);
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

/// A name cut to `width` cells with its end kept: vertices of one job often differ only
/// there. The start gets two thirds, as many names end alike too, in `: Writer`.
fn shorten(name: &str, width: usize) -> String {
    if name.width() <= width {
        return name.to_owned();
    }
    let ends = width.saturating_sub(1);
    let mut head = String::new();
    for ch in name.chars() {
        if (head.width() + ch.to_string().width()) * 3 > ends * 2 {
            break;
        }
        head.push(ch);
    }
    let mut tail: Vec<char> = Vec::new();
    let mut tail_width = 0;
    for ch in name.chars().rev() {
        tail_width += ch.to_string().width();
        if head.width() + tail_width > ends {
            break;
        }
        tail.push(ch);
    }
    let tail: String = tail.into_iter().rev().collect();
    format!("{head}…{tail}")
}

/// The first and last of the stages that fit in `width` cells, with the selected one
/// among them. `first` is where the screen was; it moves as little as possible. A stage
/// is shown whole or not at all, with `margin` cells free on a side where there are more.
fn shown_stages(
    stage_x: &[usize],
    (first, selected): (usize, usize),
    (width, margin): (usize, usize),
) -> (usize, usize) {
    let Some(end) = stage_x.len().checked_sub(1) else {
        return (0, 0);
    };
    let last_from = |first: usize| {
        let fits = |last: &usize| {
            let more = usize::from(first > 0) + usize::from(*last < end);
            stage_x[*last] + CARD_WIDTH - stage_x[first] + more * margin <= width
        };
        (first + 1..=end).take_while(fits).last().unwrap_or(first)
    };
    let selected = selected.min(end);
    let mut first = first.min(selected);
    while last_from(first) < selected {
        first += 1;
    }
    // Room that opened up on the right, as after the terminal grew.
    while first > 0 && last_from(first - 1) == end {
        first -= 1;
    }
    (first, last_from(first))
}

fn card<'a>(
    vertex: &'a Vertex,
    number: usize,
    diagnosis: Option<&Diagnosis>,
    is_selected: bool,
) -> Paragraph<'a> {
    let number_text = format!("#{number} ");
    // A space on each side, inside the corners of the frame.
    let room = (CARD_WIDTH - 4).saturating_sub(number_text.width());
    let name = shorten(&vertex.name, room);
    let mut title = Span::raw(format!(" {number_text}{name} "));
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

/// What the flow from `source` looks like, on the part that leads to `into` alone if
/// that is given; `None` where no records flow. A way is as hot as the back pressure that
/// holds its source back, graded as on its card, and its end as the vertex it leads into
/// is busy.
fn heat((detail, diagnosis): Job, source: usize, into: Option<usize>) -> Option<Heat> {
    let from = &detail.vertices[source];
    let load = from.load.as_ref()?;
    if from.status != "RUNNING" || load.records_out_per_sec.is_none_or(|rate| rate <= 0.0) {
        return None;
    }
    let backpressure_style = if diagnosis.is_some_and(|d| d.is_waiting(source + 1)) {
        waiting_style
    } else {
        backpressure_style
    };
    let held_back = load
        .backpressured_ratio
        .map(|r| Heat::of(backpressure_style(r)));
    let busy = into
        .and_then(|vertex| detail.vertices[vertex].load.as_ref()?.busy_ratio)
        .map(|ratio| Heat::of(busy_style(ratio)));
    Some(held_back.max(busy).unwrap_or(Heat::Calm))
}

pub fn render(
    frame: &mut Frame,
    area: Rect,
    title: Line<'static>,
    (detail, diagnosis): Job,
    (clock, selected, elapsed): (Clock, Option<usize>, Option<Duration>),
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
    let selected_stage = place.map_or(origin.0, |(stage, _)| stage);
    // A screen too narrow for it shows the selected card whole rather than the marks.
    let margin = if visible.0 >= CARD_WIDTH + 2 * GOES_ON {
        GOES_ON
    } else {
        0
    };
    let stages = (origin.0, selected_stage);
    let (first, last) = shown_stages(&picture.stage_x, stages, (visible.0, margin));
    origin.0 = first;
    if let Some((stage, row)) = place {
        let card_y = (dag.top(stage, row), CARD_HEIGHT);
        origin.1 = follow(origin.1, card_y, visible.1, picture.height);
    }
    let has_stages = !dag.stages.is_empty();
    let more_left = first > 0;
    let more_right = has_stages && last + 1 < dag.stages.len();
    // Only whole stages are drawn, and the lines between them.
    let left = picture.stage_x.get(first).copied().unwrap_or(0);
    let right = picture.stage_x.get(last).map_or(0, |x| x + CARD_WIDTH);
    let mut window = Window {
        buffer: frame.buffer_mut(),
        area: inner,
        origin: (
            left.saturating_sub(usize::from(more_left) * margin),
            origin.1,
        ),
    };
    hits::record(inner, Hit::Rows);
    let shown_stages: Vec<usize> = (first..=last).filter(|_| has_stages).collect();
    let shown_rows: Vec<usize> = (0..dag.rows())
        .filter(|row| overlaps(&window.rows(), row * CARD_PITCH, CARD_HEIGHT))
        .collect();

    let line_style = Style::new().fg(MUTED);
    let edge = window.origin.0 + visible.0;
    let peeked = picture
        .stage_x
        .get(last + 1)
        .filter(|x| **x + PEEK_FROM <= edge);
    let right = if more_right { edge } else { right };
    // A line that only ended at the frame would look cut off by mistake.
    let goes_on = |x: usize, directions: u8| more_right && x + 1 == edge && directions & RIGHT != 0;
    for ((y, x), directions) in &picture.lines {
        if (left..right).contains(x) && goes_on(*x, *directions) {
            window.put(*x, *y, "»", Style::new().bold());
        } else if (left..right).contains(x) {
            window.put(*x, *y, line_symbol(*directions), line_style);
        } else if margin > 0 && more_left && *x + 1 == left {
            window.put(left - GOES_ON, *y, "«", Style::new().bold());
            window.put(*x, *y, "┄", line_style);
        }
    }
    for ((y, x), text) in &picture.texts {
        // Whole or not at all: half a ship strategy names another one.
        if (left..right).contains(x) && *x + text.chars().count() <= right {
            window.put(*x, *y, text, Style::new());
        } else if margin > 0 && more_left && *x + 1 == left {
            // The arrow head into a card of the first stage on screen.
            window.put(left - GOES_ON, *y, "«", Style::new().bold());
            window.put(*x, *y, text, Style::new());
        }
    }
    if let Some(elapsed) = elapsed {
        let heat = |source: usize, into: Option<usize>| heat((detail, diagnosis), source, into);
        for ((y, x), (heat, is_front)) in picture.flow(elapsed, heat) {
            let directions = picture.lines.get(&(y, x)).copied().unwrap_or(0);
            if !(left..right).contains(&x) || goes_on(x, directions) {
                continue;
            }
            let style = Style::new().fg(heat.color(is_front)).bold();
            let is_text = picture.texts.iter().any(|((row, column), text)| {
                *row == y && (*column..*column + text.chars().count()).contains(&x)
            });
            match picture.lines.get(&(y, x)) {
                Some(directions) if !is_text => window.put(x, y, flow_symbol(*directions), style),
                _ => window.restyle(x, y, style),
            }
        }
    }
    let card_area = Rect::new(0, 0, CARD_WIDTH as u16, CARD_HEIGHT as u16);
    let peeked_stage = peeked.map(|_| last + 1);
    for stage in shown_stages.iter().chain(&peeked_stage) {
        for (row, slot) in dag.stages[*stage].iter().enumerate() {
            let top = dag.top(*stage, row);
            let Slot::Vertex(index) = slot else {
                continue;
            };
            if !overlaps(&window.rows(), top, CARD_HEIGHT) {
                continue;
            }
            let mut drawn = Buffer::empty(card_area);
            let is_selected = selected == Some(*index);
            card(&detail.vertices[*index], index + 1, diagnosis, is_selected)
                .render(card_area, &mut drawn);
            window.paste(picture.stage_x[*stage], top, &drawn);
            for line in top..top + CARD_HEIGHT {
                if let Some((x, y)) = window.position(picture.stage_x[*stage], line) {
                    let width = (CARD_WIDTH as u16).min(inner.right() - x);
                    hits::record(Rect::new(x, y, width, 1), Hit::Row(*index));
                    // Fainter, as what is cut off is not all there is of it.
                    if peeked_stage == Some(*stage) {
                        let faint = Style::new().add_modifier(Modifier::DIM);
                        frame_dim(window.buffer, Rect::new(x, y, width, 1), faint);
                    }
                }
            }
        }
    }
    if more_left || more_right {
        let stages = dag.stages.len();
        let (before, after) = (
            if more_left { "◀ " } else { "" },
            if more_right { " ▶" } else { "" },
        );
        let note = format!(
            " {before}stages {}-{} of {stages}{after} ",
            first + 1,
            last + 1
        );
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
            place: place.map(|(stage, row)| (stage, dag.top(stage, row) / CARD_PITCH)),
            shown: (&shown_stages, &shown_rows),
        };
        map.render(frame, map_area, (detail, diagnosis));
    }
}

/// The whole graph in little: a dot for each vertex in the color of its card, and a
/// frame around the stages and rows that the cards above show.
struct Map<'a> {
    dag: &'a Dag,
    /// The stage of the selected vertex, and how many cards down it is.
    place: Option<(usize, usize)>,
    shown: (&'a [usize], &'a [usize]),
}

impl Map<'_> {
    /// The dots with a cell between the stages and a line more on each side, which is
    /// where the frame runs. Where that leads through a row of dots, it leaves them be.
    fn lines(&self, (detail, diagnosis): Job) -> Vec<Line<'static>> {
        let width = 2 * self.dag.stages.len() + 1;
        let blank = || (0..width).map(|_| Span::raw(" ")).collect::<Vec<_>>();
        let mut cells: Vec<Vec<Span>> = (0..self.dag.rows() + 2).map(|_| blank()).collect();
        for (stage, slots) in self.dag.stages.iter().enumerate() {
            for (row, slot) in slots.iter().enumerate() {
                // Only the vertices: where they are is what a map is looked at for.
                let Slot::Vertex(index) = slot else {
                    continue;
                };
                let down = self.dag.top(stage, row) / CARD_PITCH;
                let vertex = &detail.vertices[*index];
                let style = concern(vertex, index + 1, diagnosis)
                    .unwrap_or_else(|| state_style(&vertex.status));
                cells[1 + down][1 + 2 * stage] = if self.place == Some((stage, down)) {
                    Span::styled("●", style.add_modifier(Modifier::REVERSED))
                } else {
                    Span::styled("●", style)
                };
            }
        }
        let (stages, rows) = self.shown;
        if let (Some(first), Some(last)) = (stages.first(), stages.last())
            && let (Some(top), Some(bottom)) = (rows.first(), rows.last())
        {
            let (left, right) = (2 * first, 2 * last + 2);
            let (top, bottom) = (*top, bottom + 2);
            for (y, line) in cells.iter_mut().enumerate().take(bottom + 1).skip(top) {
                for (x, cell) in line.iter_mut().enumerate().take(right + 1).skip(left) {
                    let symbol = match (x == left, x == right, y == top, y == bottom) {
                        (true, _, true, _) => "┌",
                        (_, true, true, _) => "┐",
                        (true, _, _, true) => "└",
                        (_, true, _, true) => "┘",
                        (true, ..) | (_, true, ..) => "│",
                        (_, _, true, _) | (_, _, _, true) => "─",
                        _ => continue,
                    };
                    if cell.content == " " {
                        *cell = Span::raw(symbol);
                    }
                }
            }
        }
        cells.into_iter().map(Line::from).collect()
    }

    fn render(&self, frame: &mut Frame, area: Rect, job: Job) {
        let mut title = " Map ".to_owned();
        if let Some((stage, _)) = self.place {
            title += &format!(" stage {} of {} ", stage + 1, self.dag.stages.len());
        }
        let block = Block::bordered().title(title);
        let inner = block.inner(area);
        frame.render_widget(block, area);

        // A graph larger than the map keeps the selected vertex in the middle.
        let (stage, row) = self.place.unwrap_or_default();
        let centered = |at: usize, visible: u16, total: usize| {
            let first = at.saturating_sub(usize::from(visible) / 2);
            let first = first.min(total.saturating_sub(usize::from(visible)));
            u16::try_from(first).unwrap_or(u16::MAX)
        };
        let across = centered(1 + 2 * stage, inner.width, 2 * self.dag.stages.len() + 1);
        let down = centered(1 + row, inner.height, self.dag.rows() + 2);
        frame.render_widget(
            Paragraph::new(self.lines(job)).scroll((down, across)),
            inner,
        );
        for (stage, slots) in self.dag.stages.iter().enumerate() {
            for (row, slot) in slots.iter().enumerate() {
                let (x, y) = (1 + 2 * stage, 1 + self.dag.top(stage, row) / CARD_PITCH);
                let on_map = x.checked_sub(across.into()).zip(y.checked_sub(down.into()));
                if let (Slot::Vertex(index), Some((x, y))) = (slot, on_map)
                    && let (Ok(x), Ok(y)) = (u16::try_from(x), u16::try_from(y))
                    && x < inner.width
                    && y < inner.height
                {
                    hits::record(Rect::new(inner.x + x, inner.y + y, 1, 1), Hit::Row(*index));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Plan, PlanInput, PlanNode, VertexLoad};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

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
        draw_at(detail, selected, size, None)
    }

    fn draw_at(
        detail: &JobDetail,
        selected: usize,
        size: (u16, u16),
        elapsed: Option<Duration>,
    ) -> (Buffer, (usize, usize)) {
        let mut terminal = Terminal::new(TestBackend::new(size.0, size.1)).unwrap();
        let mut origin = (0, 0);
        terminal
            .draw(|frame| {
                render(
                    frame,
                    frame.area(),
                    Line::from(" Graph "),
                    (detail, None),
                    (Clock::default(), Some(selected), elapsed),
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
        // The source feeds both branches and, past them, the sink. Two inputs of the sink
        // turn into one line, where their numbers tell them apart.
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
                "│┏ #1 Source ━━━━━━━━━━━┓           ┌ #2 Left ─────────────┐                         ┌ #4 Sink ─────────────┐",
                "│┃RUNNING             x2┃─┬── HASH ▶│RUNNING             x2│─────────────────── FWD ▶│RUNNING             x2│",
                "│┃busy 25%  bp 0%       ┃ │         │busy 25%  bp 0%       │ ╭─┬─ #1 BCAST, #3 HASH ▶│busy 25%  bp 0%       │",
                "│┗━━━━━━━━━━━━━━━━━━━━━━┛ │         └──────────────────────┘ │ │                     └──────────────────────┘",
                "│                         │                                  │ │",
                "│                         │         ┌ #3 Right ────────────┐ │ │",
                "│                         │         │RUNNING             x2│─╯ │",
                "│                         ├─ REBAL ▶│busy 25%  bp 0%       │   │",
                "│                         │         └──────────────────────┘   │",
                "│                         │                                    │",
                "│                         ╰────────────────────────────────────╯",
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
        let (buffer, _) = draw(&detail, 0, (160, 30));
        let rows = rows(&buffer);
        // Between the second and third stage, on the line both passing lines use.
        let shared: String = rows[6].chars().skip(59).take(8).collect();
        assert_eq!(shared, "─╮ ╰────", "{rows:#?}");
        assert_eq!(rows[1..3].concat().matches("HASH").count(), 3);
    }

    #[test]
    fn names_both_strategies_of_a_vertex_read_twice() {
        let detail = job(&[("Source", &[]), ("Join", &[(1, "HASH"), (1, "BROADCAST")])]);
        let (buffer, _) = draw(&detail, 0, (100, 30));
        assert!(rows(&buffer)[2].contains("─ HASH/BCAST ▶"));
    }

    /// Two sources, of which the first also feeds the third and fourth stage, seven cards
    /// in the third stage, and a fifth stage that does not fit on 141 columns.
    fn wide_job() -> JobDetail {
        job(&[
            ("Source: Rules", &[]),
            ("Source: Clicks", &[]),
            ("Parse clicks", &[(2, "REBALANCE"), (1, "BROADCAST")]),
            ("Sink: Store raw clicks", &[(3, "REBALANCE")]),
            ("Sink: Store raw errors", &[(3, "REBALANCE")]),
            ("Apply rules", &[(3, "REBALANCE"), (1, "BROADCAST")]),
            ("Match offers", &[(6, "FORWARD"), (1, "BROADCAST")]),
            ("Sink: Store raw views", &[(3, "REBALANCE")]),
            ("Sink: Store raw carts", &[(3, "REBALANCE")]),
            ("Sink: Store raw orders", &[(3, "REBALANCE")]),
            ("Sink: Store raw visits", &[(3, "REBALANCE")]),
            ("Sink: Notify", &[(7, "HASH")]),
        ])
    }

    fn row_of(rows: &[String], text: &str) -> usize {
        let row = rows.iter().position(|row| row.contains(text));
        row.unwrap_or_else(|| panic!("no {text} in {rows:#?}"))
    }

    #[test]
    fn leads_a_line_past_stages_level_with_the_card_it_leaves() {
        let (buffer, _) = draw(&wide_job(), 2, (141, 60));
        let rows = rows(&buffer);
        // The flow from the second source runs straight on.
        let main = row_of(&rows, "#2 Source: Clicks");
        for card in ["#3 Parse clicks", "#6 Apply rules", "#7 Match offers"] {
            assert_eq!(row_of(&rows, card), main, "{card} in {rows:#?}");
        }
        // What the first source sends past them stays on the line it leaves on, and turns
        // down only to the cards that read it.
        let first = row_of(&rows, "#1 Source: Rules");
        let turns = |turn: char| rows[first + 1].matches(turn).count();
        assert_eq!((turns('┬'), turns('╮')), (2, 1), "{rows:#?}");
        assert!(!rows[first + 4..main].concat().contains('─'), "{rows:#?}");
    }

    #[test]
    fn names_the_strategy_of_each_input_where_they_differ() {
        let (buffer, _) = draw(&wide_job(), 2, (141, 60));
        let rows = rows(&buffer);
        let card = row_of(&rows, "#7 Match offers");
        assert!(rows[card + 1].contains("─ FWD ▶"), "{rows:#?}");
        assert!(rows[card + 2].contains(" BCAST ▶"), "{rows:#?}");
        assert!(!rows.concat().contains("BCAST/"));
    }

    #[test]
    fn marks_where_the_graph_goes_on_past_the_screen() {
        // The fifth stage shows as far as there is room, with the line into it.
        let (buffer, _) = draw(&wide_job(), 2, (150, 60));
        let rows = rows(&buffer);
        assert!(rows.iter().any(|row| row.contains("stages 1-4 of 5 ▶")));
        let card = row_of(&rows, "#7 Match offers");
        assert!(rows[card].ends_with("┌ #12 Sin"), "{rows:#?}");
        assert!(rows[card + 1].ends_with("x2│─ HASH ▶│RUNNING"), "{rows:#?}");

        // Where no card fits, the line into it still shows.
        let (buffer, _) = draw(&wide_job(), 2, (141, 60));
        let rows = self::rows(&buffer);
        assert!(!rows.concat().contains("#12"), "bits of a card: {rows:#?}");
        let card = row_of(&rows, "#7 Match offers");
        assert!(rows[card + 1].ends_with("x2│─ HASH ▶"), "{rows:#?}");

        // A line that the frame cuts ends in a sign, and its ship strategy is left out
        // rather than cut.
        let (buffer, _) = draw(&wide_job(), 2, (138, 60));
        let rows = self::rows(&buffer);
        let card = row_of(&rows, "#7 Match offers");
        assert!(rows[card + 1].ends_with("x2│────»"), "{rows:#?}");
        let cut = |row: &&String| row.ends_with('─') || row.ends_with('┌');
        assert_eq!(rows[1..40].iter().find(cut), None);

        let (buffer, _) = draw(&wide_job(), 11, (141, 60));
        let rows = self::rows(&buffer);
        let card = row_of(&rows, "#12 Sink: Notify");
        assert!(rows[card + 1].contains(" HASH ▶"), "{rows:#?}");
        let before = row_of(&rows, "#3 Parse clicks");
        assert!(rows[before + 1].starts_with("│«▶│RUNNING"), "{rows:#?}");
        assert!(rows.iter().any(|row| row.contains("◀ stages 2-5 of 5")));
    }

    #[test]
    fn shows_the_selected_card_whole_on_a_screen_as_narrow_as_a_card() {
        let detail = job(&[
            ("Source", &[]),
            ("Mid", &[(1, "HASH")]),
            ("Sink", &[(2, "HASH")]),
        ]);
        for width in 26..32 {
            let mut terminal = Terminal::new(TestBackend::new(width, 30)).unwrap();
            let mut origin = (0, 0);
            let state = (Clock::default(), Some(1), None);
            terminal
                .draw(|frame| {
                    let job = (&detail, None);
                    let moved = (&mut origin, &mut Scroll::default());
                    render(
                        frame,
                        frame.area(),
                        Line::from(" Graph "),
                        job,
                        state,
                        moved,
                    );
                })
                .unwrap();
            let buffer = terminal.backend().buffer();
            let row: String = (0..width).map(|x| buffer[(x, 2)].symbol()).collect();
            assert!(row.contains("┃RUNNING             x2┃"), "{width}: {row}");
        }
    }

    #[test]
    fn frames_on_the_map_what_the_cards_show() {
        let map = |selected, height| -> Vec<String> {
            let (buffer, _) = draw(&wide_job(), selected, (141, height));
            let rows = rows(&buffer);
            let top = row_of(&rows, "┌ Map ");
            let cut = |row: &String| row.chars().skip(118).collect::<String>();
            rows[top + 1..top + 9].iter().map(cut).collect()
        };
        // All rows and the first four of five stages.
        assert_eq!(
            map(2, 60),
            [
                "┌───────┐",
                "│●      │",
                "│● ● ● ●│●",
                "│    ●  │",
                "│    ●  │",
                "│    ●  │",
                "│    ●  │",
                "│    ●  │",
            ]
        );
        // The last four stages, and of the rows what a lower screen has room for.
        assert_eq!(
            map(11, 34)[..7],
            [
                "  ┌───────┐",
                " ●│       │",
                " ●│● ● ● ●│",
                "  │  ●    │",
                "  │  ●    │",
                "  │  ●    │",
                "  └──●────┘",
            ]
        );
    }

    #[test]
    fn shows_both_ends_of_a_name_too_long_for_its_card() {
        let (buffer, _) = draw(&wide_job(), 2, (141, 60));
        let rows = rows(&buffer).concat();
        for name in ["#8 Sink: Stor… views", "#10 Sink: Stor…rders"] {
            assert!(rows.contains(name), "{name}");
        }
    }

    /// A source that sends records to a sink, drawn after so many steps of the flow.
    fn flowing(change: impl Fn(&mut JobDetail), steps: u32) -> Buffer {
        let mut detail = job(&[("Source", &[]), ("Sink", &[(1, "REBALANCE")])]);
        for vertex in &mut detail.vertices {
            vertex.load.as_mut().unwrap().records_out_per_sec = Some(100.0);
        }
        change(&mut detail);
        draw_at(&detail, 0, (100, 30), Some(FLOW_STEP * steps)).0
    }

    /// The cells from the source's frame to the sink's, with their colors.
    fn between(buffer: &Buffer) -> Vec<(String, Color)> {
        let cell = |x| (buffer[(x, 2)].symbol().to_owned(), buffer[(x, 2)].fg);
        (25..=33).map(cell).collect()
    }

    fn text(cells: &[(String, Color)]) -> String {
        cells.iter().map(|(symbol, _)| symbol.as_str()).collect()
    }

    #[test]
    fn a_piece_of_the_line_moves_to_the_next_card_while_records_flow() {
        let at = |steps| between(&flowing(|_| {}, steps));
        // The first cell of the way is 24 cells from the left, twice `FLOW_EVERY`.
        assert_eq!(text(&at(0)), "━ REBAL ▶");
        assert_eq!(at(0)[0].1, Color::LightGreen, "its front");
        // Then it runs on over the ship strategy and into the arrow head, with the rest
        // of the piece behind it.
        assert_eq!(at(2)[2], ("R".to_owned(), Color::LightGreen));
        assert_eq!(at(2)[0], ("━".to_owned(), Color::Green));
        assert_ne!(at(2)[3].1, Color::LightGreen, "not ahead of itself");
        assert_eq!(
            text(&at(3)),
            "─ REBAL ▶",
            "the line is thin again behind it"
        );
        assert_eq!(at(8)[8], ("▶".to_owned(), Color::LightGreen));
        assert_eq!(at(12), at(0), "and starts again");

        let detail = job(&[("Source", &[]), ("Sink", &[(1, "REBALANCE")])]);
        let (still, _) = draw(&detail, 0, (100, 30));
        assert_eq!(text(&between(&still)), "─ REBAL ▶", "switched off");
    }

    #[test]
    fn the_flow_stands_where_no_records_leave_the_vertex() {
        let idle = |detail: &mut JobDetail| {
            detail.vertices[0]
                .load
                .as_mut()
                .unwrap()
                .records_out_per_sec = Some(0.0);
        };
        let failed = |detail: &mut JobDetail| detail.vertices[0].status = "FAILED".into();
        for steps in 0..12 {
            for buffer in [flowing(idle, steps), flowing(failed, steps)] {
                let colors: Vec<Color> = between(&buffer).into_iter().map(|cell| cell.1).collect();
                let is_flow = |color: &Color| [Color::Green, Color::LightGreen].contains(color);
                assert!(!colors.iter().any(is_flow), "step {steps}");
            }
        }
    }

    #[test]
    fn the_flow_is_as_hot_as_the_back_pressure_and_the_vertex_it_leads_to() {
        let held_back = |detail: &mut JobDetail| {
            detail.vertices[0]
                .load
                .as_mut()
                .unwrap()
                .backpressured_ratio = Some(0.3);
        };
        assert_eq!(
            between(&flowing(held_back, 0))[0],
            ("━".to_owned(), Color::LightYellow)
        );

        let busy = |detail: &mut JobDetail| {
            detail.vertices[1].load.as_mut().unwrap().busy_ratio = Some(0.9);
        };
        assert_eq!(
            between(&flowing(busy, 0))[0],
            ("━".to_owned(), Color::LightRed)
        );
    }

    #[test]
    fn only_the_end_of_a_line_takes_the_color_of_the_vertex_it_leads_to() {
        // The source feeds a vertex with little to do and a busy one under it.
        let mut detail = job(&[
            ("Source", &[]),
            ("Cool", &[(1, "HASH")]),
            ("Busy", &[(1, "HASH")]),
        ]);
        detail.vertices[0]
            .load
            .as_mut()
            .unwrap()
            .records_out_per_sec = Some(100.0);
        detail.vertices[2].load.as_mut().unwrap().busy_ratio = Some(0.9);
        let mut red = BTreeSet::new();
        for steps in 0..FLOW_EVERY as u32 {
            let (buffer, _) = draw_at(&detail, 0, (100, 30), Some(FLOW_STEP * steps));
            let between = (25..=34).flat_map(|x| (1..12).map(move |y| (x, y)));
            let is_red = |position: &(u16, u16)| {
                [Color::Red, Color::LightRed].contains(&buffer[*position].fg)
            };
            red.extend(between.filter(is_red));
            if steps == 0 {
                // Where the two ways are still one.
                assert_eq!(buffer[(25, 2)].fg, Color::LightGreen);
            }
        }
        // The line into the busy one, after the column where it turns.
        let after_the_turn: BTreeSet<(u16, u16)> = (27..=34).map(|x| (x, 8)).collect();
        assert_eq!(red, after_the_turn);
    }

    #[test]
    fn the_flow_keeps_its_pace_where_a_line_turns_and_passes_a_stage() {
        // The source feeds the sink past one stage, down and under the card in between.
        let mut detail = job(&[
            ("Source", &[]),
            ("Mid", &[(1, "HASH")]),
            ("Sink", &[(1, "HASH"), (2, "HASH")]),
        ]);
        detail.vertices[0]
            .load
            .as_mut()
            .unwrap()
            .records_out_per_sec = Some(100.0);
        let lit = |steps: u32| -> Vec<(u16, u16)> {
            let (buffer, _) = draw_at(&detail, 0, (120, 30), Some(FLOW_STEP * steps));
            let is_piece = |position: &(u16, u16)| {
                let cell = &buffer[*position];
                cell.fg == Color::LightGreen && position.1 < 12 && cell.symbol() != "●"
            };
            let cells = (1..119).flat_map(|x| (1..12).map(move |y| (x, y)));
            cells.filter(is_piece).collect()
        };
        // A piece is next to where one was a step before, or starts at the source: never
        // a jump.
        let mut before = lit(0);
        for steps in 1..40 {
            let now = lit(steps);
            for cell in &now {
                let near = |old: &(u16, u16)| old.0.abs_diff(cell.0) + old.1.abs_diff(cell.1) == 1;
                assert!(
                    cell.0 == 25 || before.iter().any(near),
                    "{cell:?} after {before:?}"
                );
            }
            before = now;
        }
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
            rows.iter().any(|row| row.contains("stages 10-12 of 12")),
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
