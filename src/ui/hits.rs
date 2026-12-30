//! Where on the screen a click or the wheel means something. Whatever draws a tab, a row
//! or a card says so here, and the next mouse event is looked up in what the last drawing
//! left.

use std::cell::RefCell;

use ratatui::crossterm::event::KeyCode;
use ratatui::layout::{Position, Rect};

use crate::CheckpointTab;
use crate::api::{JobSection, VertexTab};

/// What a click on an area does.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Hit {
    /// What that key does.
    Key(KeyCode),
    /// Jobs, Cluster or Analysis, by position.
    View(usize),
    VertexTab(VertexTab),
    CheckpointTab(CheckpointTab),
    /// The usual, the custom or all metrics of a vertex, by position.
    Metrics(u8),
    /// A page of the Job section.
    Page(JobSection),
    /// A row of the table, a card or a dot on the map: it becomes the selected one, and
    /// the one that is selected already opens.
    Row(usize),
    /// Where the wheel moves the selection, and not what the panel under it shows.
    Rows,
}

thread_local! {
    // Kept apart from the arguments of some thirty drawing functions, which would all
    // carry it for the few that record something. Per thread, as tests draw side by side.
    static AREAS: RefCell<Vec<(Rect, Hit)>> = const { RefCell::new(Vec::new()) };
}

/// Forgets the last drawing.
pub fn clear() {
    AREAS.with_borrow_mut(Vec::clear);
}

pub fn record(area: Rect, target: Hit) {
    AREAS.with_borrow_mut(|areas| areas.push((area, target)));
}

/// What a click at that cell does. What was drawn last is on top.
pub fn at(column: u16, row: u16) -> Option<Hit> {
    let is_there = |(area, target): &&(Rect, Hit)| {
        *target != Hit::Rows && area.contains(Position::new(column, row))
    };
    AREAS.with_borrow(|areas| areas.iter().rev().find(is_there).map(|(_, target)| *target))
}

pub fn is_over_rows(column: u16, row: u16) -> bool {
    let is_there = |(area, target): &(Rect, Hit)| {
        *target == Hit::Rows && area.contains(Position::new(column, row))
    };
    AREAS.with_borrow(|areas| areas.iter().any(is_there))
}
