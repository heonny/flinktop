//! The job graph, as cards or as a list. The list has one row per vertex in the order data
//! flows, with lanes for the edges to its left, as `git log --graph` draws commits.

use std::collections::BTreeSet;
use std::time::Instant;

use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Row};

use super::drilldown::{ScrollTable, render_scroll_table};
use super::{
    Scroll, backpressure_style, busy_style, clock::Clock, column_widths, diagnosis, fitted_row,
    inputs_cell, ratio_span, state_style,
};
use crate::api::JobDetail;
use crate::diagnosis::Diagnosis;

mod cards;
mod layout;

pub use layout::Direction;

/// How the Graph page shows the job, and which part of a large graph.
#[derive(Default)]
pub struct GraphView {
    /// Chosen with `m` in place of the cards.
    pub is_list: bool,
    /// The first stage of the cards on screen, and their first line.
    origin: (usize, usize),
    /// Whether the cards were drawn last; on a small screen the list takes their place.
    has_cards: bool,
    /// Switched off with `f`: the lines do not show the flow.
    pub is_still: bool,
    /// Since when the flow runs; set when the cards are first drawn.
    flows_since: Option<Instant>,
}

impl GraphView {
    /// Whether the keys move between cards rather than scroll the list.
    pub fn has_cards(&self) -> bool {
        self.has_cards
    }
}

/// The vertex a key leads to from the selected one.
pub fn step(detail: &JobDetail, selected: usize, direction: Direction) -> Option<usize> {
    dag(detail).step(selected, direction)
}

fn dag(detail: &JobDetail) -> layout::Dag {
    layout::Dag::new(&inputs(detail))
}

/// The inputs of each vertex by index.
fn inputs(detail: &JobDetail) -> Vec<BTreeSet<usize>> {
    let inputs_of = |vertex: &crate::api::Vertex| {
        let inputs = detail.inputs_of(&vertex.id).iter();
        inputs
            .filter_map(|input| Some(detail.vertex_number(&input.id)? - 1))
            .collect()
    };
    detail.vertices.iter().map(inputs_of).collect()
}

pub fn render(
    frame: &mut Frame,
    area: Rect,
    title: Line<'static>,
    (detail, diagnosis): (&JobDetail, Option<&Diagnosis>),
    (clock, selected): (Clock, Option<usize>),
    (view, scroll): (&mut GraphView, &mut Scroll),
) {
    let (width, height) = cards::MIN_SIZE;
    view.has_cards = !view.is_list && area.width >= width && area.height >= height;
    if view.has_cards {
        let job = (detail, diagnosis);
        let state = (&mut view.origin, scroll);
        let since = *view.flows_since.get_or_insert_with(Instant::now);
        let elapsed = (!view.is_still).then(|| since.elapsed());
        cards::render(frame, area, title, job, (clock, selected, elapsed), state);
    } else {
        render_list(frame, area, title, detail, diagnosis, scroll);
    }
}

fn render_list(
    frame: &mut Frame,
    area: Rect,
    title: Line<'static>,
    detail: &JobDetail,
    diagnosis: Option<&Diagnosis>,
    scroll: &mut Scroll,
) {
    let drawn = draw(&inputs(detail));
    let gutter = drawn.iter().map(|row| row.lanes.chars().count()).max();
    let gutter = u16::try_from(gutter.unwrap_or(0)).unwrap_or(u16::MAX);
    let widths = vec![
        Constraint::Length(gutter),
        Constraint::Fill(1),
        Constraint::Length(20),
        Constraint::Length(4),
        Constraint::Length(5),
        Constraint::Length(5),
    ];
    let columns = column_widths(area, &widths);
    let rows = drawn.into_iter().map(|row| {
        let Some(index) = row.vertex else {
            return Row::new([row.lanes]);
        };
        let vertex = &detail.vertices[index];
        let number = index + 1;
        let style = match diagnosis.and_then(|d| d.bottleneck_at(number)) {
            Some(finding) => diagnosis::severity_style(finding.severity()),
            None => Style::new(),
        };
        let load = vertex.load.as_ref();
        let cells = [
            Span::styled(row.lanes, state_style(&vertex.status)),
            Span::styled(format!("#{number} {}", vertex.name), style),
            Span::raw(inputs_cell(detail, vertex)),
            Span::raw(vertex.parallelism.to_string()),
            ratio_span(load.and_then(|l| l.busy_ratio), busy_style),
            ratio_span(load.and_then(|l| l.backpressured_ratio), backpressure_style),
        ];
        fitted_row(cells, &columns)
    });
    let table = ScrollTable {
        header: &["", "VERTEX", "INPUT", "PAR", "BUSY", "BP"],
        rows: rows.collect(),
        widths,
    };
    render_scroll_table(frame, area, Block::bordered().title(title), table, scroll);
}

#[derive(Debug, PartialEq)]
struct DrawnRow {
    lanes: String,
    /// `None` for a row that only joins or splits lanes.
    vertex: Option<usize>,
}

/// `inputs` lists each vertex's inputs by index. They come before the vertex, as Flink
/// sorts the vertices topologically.
fn draw(inputs: &[BTreeSet<usize>]) -> Vec<DrawnRow> {
    let mut rows = Vec::new();
    // The vertex each lane leads to.
    let mut lanes: Vec<Option<usize>> = Vec::new();
    for vertex in 0..inputs.len() {
        let arriving: Vec<usize> = positions(&lanes, vertex);
        let column = match arriving.split_first() {
            Some((first, rest)) => {
                if let Some(last) = rest.last() {
                    rows.push(connector(&lanes, *first, rest, ['┴', '╯']));
                    debug_assert!(first < last);
                    for lane in rest {
                        lanes[*lane] = None;
                    }
                }
                *first
            }
            None => free_lane(&mut lanes, 0),
        };
        lanes[column] = Some(vertex);
        rows.push(DrawnRow {
            lanes: cells(&lanes, |lane| (lane == column).then_some('●')),
            vertex: Some(vertex),
        });
        lanes[column] = None;

        let mut consumers = (0..inputs.len()).filter(|i| inputs[*i].contains(&vertex));
        if let Some(consumer) = consumers.next() {
            lanes[column] = Some(consumer);
        }
        let mut leaving = Vec::new();
        for consumer in consumers {
            let lane = free_lane(&mut lanes, column + 1);
            lanes[lane] = Some(consumer);
            leaving.push(lane);
        }
        if !leaving.is_empty() {
            rows.push(connector(&lanes, column, &leaving, ['┬', '╮']));
        }
        while lanes.last() == Some(&None) {
            lanes.pop();
        }
    }
    rows
}

fn positions(lanes: &[Option<usize>], vertex: usize) -> Vec<usize> {
    let leads_to = |lane: &usize| lanes[*lane] == Some(vertex);
    (0..lanes.len()).filter(leads_to).collect()
}

/// The first unused lane from `from` on, added if there is none.
fn free_lane(lanes: &mut Vec<Option<usize>>, from: usize) -> usize {
    let free = (from..lanes.len()).find(|lane| lanes[*lane].is_none());
    free.unwrap_or_else(|| {
        lanes.push(None);
        lanes.len() - 1
    })
}

fn cells(lanes: &[Option<usize>], special: impl Fn(usize) -> Option<char>) -> String {
    let cell = |(lane, target): (usize, &Option<usize>)| {
        special(lane).unwrap_or(if target.is_some() { '│' } else { ' ' })
    };
    let drawn: Vec<String> = lanes
        .iter()
        .enumerate()
        .map(|c| cell(c).to_string())
        .collect();
    drawn.join(" ").trim_end().to_owned()
}

/// A horizontal line from lane `from` to the lanes in `to`, all to its right.
fn connector(
    lanes: &[Option<usize>],
    from: usize,
    to: &[usize],
    [middle, end]: [char; 2],
) -> DrawnRow {
    let last = to.last().copied().unwrap_or(from);
    let mut drawn = String::new();
    for (lane, target) in lanes.iter().enumerate() {
        drawn.push(match lane {
            _ if lane == from => '├',
            _ if lane == last => end,
            _ if to.contains(&lane) => middle,
            _ if (from..last).contains(&lane) && target.is_some() => '┼',
            _ if (from..last).contains(&lane) => '─',
            _ if target.is_some() => '│',
            _ => ' ',
        });
        drawn.push(if (from..last).contains(&lane) {
            '─'
        } else {
            ' '
        });
    }
    DrawnRow {
        lanes: drawn.trim_end().to_owned(),
        vertex: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drawn(inputs: &[&[usize]]) -> Vec<String> {
        let inputs: Vec<BTreeSet<usize>> = inputs
            .iter()
            .map(|inputs| inputs.iter().copied().collect())
            .collect();
        draw(&inputs)
            .into_iter()
            .map(|row| match row.vertex {
                Some(vertex) => format!("{} {vertex}", row.lanes),
                None => row.lanes,
            })
            .collect()
    }

    #[test]
    fn draws_a_chain_without_connectors() {
        assert_eq!(drawn(&[&[], &[0], &[1]]), ["● 0", "● 1", "● 2"]);
    }

    #[test]
    fn splits_and_joins_a_diamond() {
        assert_eq!(
            drawn(&[&[], &[0], &[0], &[1, 2]]),
            ["● 0", "├─╮", "● │ 1", "│ ● 2", "├─╯", "● 3"]
        );
    }

    #[test]
    fn keeps_independent_parts_apart() {
        assert_eq!(
            drawn(&[&[], &[], &[0], &[1]]),
            ["● 0", "│ ● 1", "● │ 2", "  ● 3"]
        );
    }

    #[test]
    fn crosses_a_lane_that_leads_elsewhere() {
        // 0 feeds 3 and 4, 1 feeds 3, 2 feeds 4.
        assert_eq!(
            drawn(&[&[], &[], &[], &[0, 1], &[0, 2]]),
            [
                "● 0",
                "├─╮",
                "│ │ ● 1",
                "│ │ │ ● 2",
                "├─┼─╯ │",
                "● │   │ 3",
                "  ├───╯",
                "  ● 4"
            ]
        );
    }

    #[test]
    fn draws_every_vertex_once_whatever_the_shape() {
        // Every vertex reads from all before it, the most lanes there can be.
        let inputs: Vec<BTreeSet<usize>> = (0..12).map(|n| (0..n).collect()).collect();
        let vertices: Vec<usize> = draw(&inputs).iter().filter_map(|row| row.vertex).collect();
        assert_eq!(vertices, (0..12).collect::<Vec<_>>());
    }
}
