use std::collections::BTreeMap;

use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::{Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Cell, Paragraph, Row, Table, TableState, Wrap};

use super::{Scroll, vertex::tasks_text};
use super::{
    backpressure_style, busy_style, clamp_scroll, column_widths, ellipsize, fitted_row, format_ago,
    format_bytes, format_count, format_duration, format_millis, ratio_span, state_style,
};
use crate::api::{
    CheckpointSubtask, LoadedPanel, PanelData, PanelTab, SubtaskTimes, SubtaskWatermark,
    VertexTotals,
};

struct Body<'a> {
    rows: Vec<Row<'a>>,
    note: Option<Line<'a>>,
    /// Shown in place of the table when there are no rows.
    empty: &'static str,
}

/// The data of `panel` once it holds the wanted vertex and tab: the snapshot still carries
/// the previous ones until the poller catches up. Until then, and after an error, this
/// draws a message instead.
pub fn loaded_data<'a>(
    frame: &mut Frame,
    area: Rect,
    block: &Block,
    (vertex_id, tab): (&str, &PanelTab),
    panel: Option<&'a LoadedPanel>,
) -> Option<&'a PanelData> {
    let loaded = panel.filter(|p| p.watch.tab == *tab && p.watch.vertex_id == vertex_id);
    match loaded.map(|panel| &panel.data) {
        None => {
            let text = Paragraph::new("Loading...").block(block.clone());
            frame.render_widget(text, area);
            None
        }
        Some(Err(error)) => {
            let title = match tab {
                PanelTab::Vertex(tab) => tab.title(),
                PanelTab::Metrics(_) => "the metrics",
                PanelTab::FlameGraph(_) => "the flame graph",
                PanelTab::Checkpoint(_) => "the subtasks",
            };
            let text = format!("Could not load {title}: {error}").red();
            let message = Paragraph::new(text).wrap(Wrap { trim: true });
            frame.render_widget(message.block(block.clone()), area);
            None
        }
        Some(Ok(data)) => Some(data),
    }
}

pub struct ScrollTable<'a> {
    pub header: &'a [&'static str],
    pub rows: Vec<Row<'a>>,
    pub widths: Vec<Constraint>,
}

/// A table without a selected row; `scroll` is the first row on screen.
pub fn render_scroll_table(
    frame: &mut Frame,
    area: Rect,
    mut block: Block,
    table: ScrollTable,
    scroll: &mut Scroll,
) {
    let rows = u16::try_from(table.rows.len()).unwrap_or(u16::MAX);
    let borders_and_header = 3;
    if let Some(range) = clamp_scroll(scroll, rows, area.height.saturating_sub(borders_and_header))
    {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
    let table = Table::new(table.rows, table.widths)
        .header(Row::new(table.header.iter().copied()).bold())
        .block(block);
    let mut state = TableState::new().with_offset(usize::from(scroll.top));
    frame.render_stateful_widget(table, area, &mut state);
}

/// A panel tab as a table of the vertex's subtasks, or whatever else the tab lists.
pub fn render(frame: &mut Frame, area: Rect, block: Block, data: &PanelData, scroll: &mut Scroll) {
    let (header, widths) = layout(data);
    let body = body(data, &column_widths(area, &widths));
    if body.rows.is_empty() {
        let text = Paragraph::new(body.empty).wrap(Wrap { trim: true });
        frame.render_widget(text.block(block), area);
        return;
    }
    let mut block = block;
    if let Some(note) = body.note {
        block = block.title_bottom(note);
    }
    let table = ScrollTable {
        header: &header,
        rows: body.rows,
        widths,
    };
    render_scroll_table(frame, area, block, table, scroll);
}

fn checkpoint_cells(subtask: &CheckpointSubtask) -> [Span<'static>; 9] {
    let index = Span::raw(subtask.index.to_string());
    if !subtask.is_acknowledged() {
        let blank = || Span::raw("-");
        return [
            index,
            blank(),
            blank(),
            blank(),
            blank(),
            blank(),
            blank(),
            blank(),
            "not acked".yellow(),
        ];
    }
    [
        index,
        format_millis(subtask.end_to_end_duration).into(),
        format_millis(subtask.start_delay).into(),
        format_millis(subtask.alignment.duration).into(),
        format_millis(subtask.checkpoint.sync).into(),
        format_millis(subtask.checkpoint.asynchronous).into(),
        format_bytes(subtask.checkpointed_size).into(),
        format_bytes(subtask.alignment.persisted).into(),
        match (subtask.aborted, subtask.unaligned_checkpoint) {
            (true, _) => "aborted".red(),
            (false, true) => "unaligned".into(),
            (false, false) => "".into(),
        },
    ]
}

const TRAFFIC_HEADER: [&str; 4] = ["REC IN", "REC OUT", "BYTES IN", "BYTES OUT"];
const TRAFFIC_WIDTHS: [Constraint; 4] = [
    Constraint::Length(13),
    Constraint::Length(13),
    Constraint::Length(9),
    Constraint::Length(9),
];

fn layout(data: &PanelData) -> (Vec<&'static str>, Vec<Constraint>) {
    use Constraint::{Fill, Length};
    let (header, widths): (&[&str], &[Constraint]) = match data {
        PanelData::SubTasks(_) => (
            &["#", "STATUS", "ATT", "HOST", "DURATION"],
            &[Length(3), Length(12), Length(3), Fill(1), Length(8)],
        ),
        PanelData::Attempts(_) => (
            &["#", "ATT", "STATUS", "HOST", "STARTED", "DURATION"],
            &[
                Length(3),
                Length(3),
                Length(8),
                Fill(1),
                Length(11),
                Length(8),
            ],
        ),
        PanelData::TaskManagers(_) => (
            &["HOST", "TASKMANAGER", "TASKS", "DURATION"],
            &[Fill(1), Fill(1), Length(16), Length(8)],
        ),
        PanelData::BackPressure(_) => (
            &["#", "LEVEL", "BP", "IDLE", "BUSY"],
            &[Length(3), Length(6), Length(5), Length(5), Length(5)],
        ),
        PanelData::Watermarks(_) => (
            &["#", "WATERMARK", "AGE", ""],
            &[Length(3), Length(15), Length(12), Fill(1)],
        ),
        PanelData::Accumulators(_) => (
            &["SCOPE", "NAME", "TYPE", "VALUE"],
            &[Length(11), Fill(1), Length(20), Fill(1)],
        ),
        PanelData::Checkpoint(_) => (
            &[
                "#",
                "DURATION",
                "DELAY",
                "ALIGN",
                "SYNC",
                "ASYNC",
                "SIZE",
                "PERSISTED",
                "",
            ],
            &[
                Length(3),
                Length(8),
                Length(8),
                Length(8),
                Length(7),
                Length(7),
                Length(9),
                Length(9),
                Fill(1),
            ],
        ),
        // Drawn by modules of their own.
        PanelData::Metrics(_) | PanelData::FlameGraph(_) => (&[], &[]),
        PanelData::Timeline(_) => (
            &["#", "HOST", "TIMELINE", "STARTUP", "DURATION"],
            &[Length(3), Length(24), Fill(1), Length(8), Length(8)],
        ),
    };
    let mut header = header.to_vec();
    let mut widths = widths.to_vec();
    if matches!(data, PanelData::Attempts(_)) {
        header.extend(&TRAFFIC_HEADER[..2]);
        widths.extend(&TRAFFIC_WIDTHS[..2]);
    }
    if matches!(data, PanelData::SubTasks(_) | PanelData::TaskManagers(_)) {
        header.extend(TRAFFIC_HEADER);
        widths.extend(TRAFFIC_WIDTHS);
    }
    (header, widths)
}

fn traffic(totals: &VertexTotals) -> [Span<'static>; 4] {
    [
        format_count(totals.read_records).into(),
        format_count(totals.write_records).into(),
        format_bytes(totals.read_bytes).into(),
        format_bytes(totals.write_bytes).into(),
    ]
}

fn body<'a>(data: &'a PanelData, columns: &[u16]) -> Body<'a> {
    match data {
        PanelData::SubTasks(subtasks) => Body {
            rows: subtasks
                .iter()
                .map(|subtask| {
                    let cells = [
                        Span::raw(subtask.subtask.to_string()),
                        Span::styled(subtask.status.as_str(), state_style(&subtask.status)),
                        Span::raw(subtask.attempt.to_string()),
                        Span::raw(subtask.endpoint.as_str()),
                        Span::raw(format_duration(subtask.duration)),
                    ];
                    fitted_row(cells.into_iter().chain(traffic(&subtask.metrics)), columns)
                })
                .collect(),
            note: None,
            empty: "No subtasks.",
        },
        PanelData::Attempts(earlier) => Body {
            rows: earlier
                .shown
                .iter()
                .map(|attempt| {
                    let cells = [
                        Span::raw(attempt.subtask.to_string()),
                        Span::raw(attempt.attempt.to_string()),
                        Span::styled(attempt.status.as_str(), state_style(&attempt.status)),
                        Span::raw(attempt.endpoint.as_str()),
                        Span::raw(format_ago(attempt.start_time)),
                        Span::raw(format_millis(attempt.duration)),
                    ];
                    let traffic = traffic(&attempt.metrics).into_iter().take(2);
                    fitted_row(cells.into_iter().chain(traffic), columns)
                })
                .collect(),
            note: Some(if earlier.shown.len() < earlier.total as usize {
                format!(" latest {} of {} ", earlier.shown.len(), earlier.total).into()
            } else {
                " why they ended: 3 Exceptions ".into()
            }),
            empty: "No earlier attempts: no subtask of this vertex was restarted.",
        },
        PanelData::TaskManagers(taskmanagers) => Body {
            rows: taskmanagers
                .iter()
                .map(|tm| {
                    let cells = [
                        Span::raw(tm.endpoint.as_str()),
                        Span::raw(tm.taskmanager_id.as_str()),
                        Span::styled(tasks_text(&tm.status_counts), state_style(&tm.status)),
                        Span::raw(format_duration(tm.duration)),
                    ];
                    fitted_row(cells.into_iter().chain(traffic(&tm.metrics)), columns)
                })
                .collect(),
            note: None,
            empty: "No TaskManagers.",
        },
        PanelData::BackPressure(back_pressure) => Body {
            rows: back_pressure
                .subtasks
                .iter()
                .map(|subtask| {
                    Row::new([
                        Span::raw(subtask.subtask.to_string()),
                        Span::styled(subtask.level.as_str(), level_style(&subtask.level)),
                        ratio_span(subtask.ratio, backpressure_style),
                        ratio_span(subtask.idle_ratio, |_| Style::new()),
                        ratio_span(subtask.busy_ratio, busy_style),
                    ])
                })
                .collect(),
            note: back_pressure.is_sampled().then(|| {
                Line::from(vec![
                    " vertex ".into(),
                    Span::styled(
                        back_pressure.level.as_str(),
                        level_style(&back_pressure.level),
                    ),
                    " ".into(),
                ])
            }),
            empty: "Flink has no back pressure sample for this vertex.",
        },
        PanelData::Checkpoint(checkpoint) => Body {
            rows: checkpoint
                .subtasks
                .iter()
                .map(|subtask| fitted_row(checkpoint_cells(subtask), columns))
                .collect(),
            note: None,
            empty: "No subtasks.",
        },
        PanelData::Watermarks(watermarks) => watermark_body(watermarks),
        PanelData::Accumulators(accumulators) => {
            let vertex = accumulators
                .vertex
                .iter()
                .map(|accumulator| ("vertex".to_owned(), accumulator));
            let subtasks = accumulators.subtasks.iter().flat_map(|subtask| {
                let scope = format!("subtask {}", subtask.subtask);
                subtask
                    .user_accumulators
                    .iter()
                    .map(move |accumulator| (scope.clone(), accumulator))
            });
            Body {
                rows: vertex
                    .chain(subtasks)
                    .map(|(scope, accumulator)| {
                        let cells = [
                            Span::raw(scope),
                            Span::raw(accumulator.name.as_str()),
                            Span::raw(accumulator.kind.as_str()),
                            Span::raw(accumulator.value.as_str()),
                        ];
                        fitted_row(cells, columns)
                    })
                    .collect(),
                note: None,
                empty: "No user accumulators.",
            }
        }
        PanelData::Metrics(_) | PanelData::FlameGraph(_) => Body {
            rows: Vec::new(),
            note: None,
            empty: "",
        },
        PanelData::Timeline(times) => timeline_body(times, columns),
    }
}

fn level_style(level: &str) -> Style {
    match level {
        "high" => Style::new().red().bold(),
        "low" => Style::new().yellow(),
        _ => Style::new(),
    }
}

/// The subtasks that keep event time back for whatever reads from this vertex: the ones
/// without a watermark while others have one, otherwise the ones with the lowest
/// watermark. Nobody is flagged when all agree.
fn lagging(watermarks: &[SubtaskWatermark]) -> Vec<bool> {
    let received = || watermarks.iter().filter_map(|w| w.watermark);
    let (Some(lowest), Some(highest)) = (received().min(), received().max()) else {
        return vec![false; watermarks.len()];
    };
    let some_missing = watermarks.iter().any(|w| w.watermark.is_none());
    watermarks
        .iter()
        .map(|w| match w.watermark {
            None => true,
            Some(watermark) => !some_missing && lowest < highest && watermark == lowest,
        })
        .collect()
}

/// Flink's `Watermark.MAX_WATERMARK`, which a source sends when it finishes.
const END_OF_INPUT: i64 = i64::MAX;

fn watermark_body(watermarks: &[SubtaskWatermark]) -> Body<'_> {
    let rows = watermarks
        .iter()
        .zip(lagging(watermarks))
        .map(|(subtask, lags)| {
            let (watermark, age) = match subtask.watermark {
                Some(END_OF_INPUT) => ("end of input".to_owned(), "-".to_owned()),
                Some(ms) => (ms.to_string(), format_ago(ms)),
                None => ("-".to_owned(), "-".to_owned()),
            };
            let flag = match (lags, subtask.watermark) {
                (false, _) => "",
                (true, Some(_)) => "lowest",
                (true, None) => "none yet, the others have one",
            };
            Row::new([
                Span::raw(subtask.subtask.to_string()),
                Span::raw(watermark),
                Span::raw(age),
                flag.yellow(),
            ])
        })
        .collect();
    let lowest = watermarks.iter().filter_map(|w| w.watermark).min();
    Body {
        rows,
        note: Some(match lowest {
            Some(END_OF_INPUT) => " every input has ended ".into(),
            Some(ms) => format!(" lowest {ms}, {} ", format_ago(ms)).into(),
            None => " no watermark received yet ".into(),
        }),
        empty: "No watermarks: this vertex has no input, or Flink has not reported any yet.",
    }
}

/// Later states win when two share a millisecond, so the order matters.
const LIFECYCLE: [&str; 10] = [
    "CREATED",
    "SCHEDULED",
    "DEPLOYING",
    "INITIALIZING",
    "RUNNING",
    "RECONCILING",
    "CANCELING",
    "FINISHED",
    "CANCELED",
    "FAILED",
];

fn entered(timestamps: &BTreeMap<String, i64>) -> impl Iterator<Item = (i64, &'static str)> {
    LIFECYCLE.into_iter().filter_map(|state| {
        let at = *timestamps.get(state)?;
        (at > 0).then_some((at, state))
    })
}

/// The state a subtask was in at `at`: the last one it had entered by then.
fn state_at(timestamps: &BTreeMap<String, i64>, at: i64) -> Option<&'static str> {
    entered(timestamps)
        .filter(|(entered_at, _)| *entered_at <= at)
        .max_by_key(|(entered_at, _)| *entered_at)
        .map(|(_, state)| state)
}

/// One state per cell of a bar `width` cells wide that spans `start` to `end`, sampled
/// at each cell's middle. A state shorter than a cell can fall between two samples.
fn bar_states(
    timestamps: &BTreeMap<String, i64>,
    start: i64,
    end: i64,
    width: u16,
) -> Vec<Option<&'static str>> {
    // i128: a server that sends an absurd `now` must not overflow the multiplication.
    let (start, span, cells) = (
        i128::from(start),
        i128::from(end) - i128::from(start),
        i128::from(width),
    );
    (0..cells)
        .map(|cell| {
            let middle = start + span * (2 * cell + 1) / (2 * cells);
            state_at(timestamps, i64::try_from(middle).unwrap_or(i64::MAX))
        })
        .collect()
}

fn bar(states: &[Option<&'static str>]) -> Line<'static> {
    let spans = states.chunk_by(|a, b| a == b).map(|run| match run[0] {
        Some(state) => Span::styled("█".repeat(run.len()), state_style(state)),
        None => Span::raw(" ".repeat(run.len())),
    });
    Line::from(spans.collect::<Vec<_>>())
}

/// The bars run from the first subtask's creation to the JobManager's `now`. Once every
/// subtask is in its final state they end at the last state change instead, so a job
/// that finished long ago still shows how it ran.
fn timeline_body<'a>(times: &'a SubtaskTimes, columns: &[u16]) -> Body<'a> {
    let all = || times.subtasks.iter().flat_map(|s| entered(&s.timestamps));
    let start = all().map(|(at, _)| at).min().unwrap_or(0);
    let last_change = all().map(|(at, _)| at).max().unwrap_or(0);
    let all_final = times.subtasks.iter().all(|subtask| {
        let state = state_at(&subtask.timestamps, i64::MAX);
        matches!(state, Some("FINISHED" | "CANCELED" | "FAILED"))
    });
    let end = if all_final {
        last_change
    } else {
        times.now.max(last_change)
    };
    let width = |column: usize| columns.get(column).copied().unwrap_or(0);

    let rows = times
        .subtasks
        .iter()
        .map(|subtask| {
            let entered_at = |state: &str| subtask.timestamps.get(state).copied().unwrap_or(0);
            let startup = match (entered_at("CREATED"), entered_at("RUNNING")) {
                (created, running) if created > 0 && running >= created => {
                    format_millis(running - created)
                }
                _ => "-".to_owned(),
            };
            let host = Span::raw(subtask.endpoint.as_str());
            Row::new([
                Cell::from(subtask.subtask.to_string()),
                Cell::from(ellipsize(host, usize::from(width(1)))),
                Cell::from(bar(&bar_states(&subtask.timestamps, start, end, width(2)))),
                Cell::from(startup),
                Cell::from(format_duration(subtask.duration)),
            ])
        })
        .collect();

    let mut legend = vec![Span::raw(" ")];
    for state in LIFECYCLE {
        if all().any(|(_, entered)| entered == state) {
            legend.push(Span::styled(state, state_style(state)));
            legend.push(Span::raw(" "));
        }
    }
    Body {
        rows,
        note: Some(Line::from(legend)),
        empty: "No subtasks.",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watermarks(values: &[Option<i64>]) -> Vec<SubtaskWatermark> {
        (0..)
            .zip(values)
            .map(|(subtask, watermark)| SubtaskWatermark {
                subtask,
                watermark: *watermark,
            })
            .collect()
    }

    #[test]
    fn flags_the_subtasks_that_hold_event_time_back() {
        assert_eq!(lagging(&watermarks(&[Some(5), Some(5)])), [false, false]);
        assert_eq!(lagging(&watermarks(&[None, None])), [false, false]);
        assert_eq!(
            lagging(&watermarks(&[Some(9), Some(5), Some(5)])),
            [false, true, true]
        );
        assert_eq!(
            lagging(&watermarks(&[Some(9), None, Some(5)])),
            [false, true, false]
        );
    }

    #[test]
    fn samples_the_state_of_each_bar_cell() {
        let timestamps: BTreeMap<String, i64> = [
            ("CREATED", 100),
            ("SCHEDULED", 100),
            ("RUNNING", 150),
            ("FINISHED", 200),
            ("FAILED", 0),
        ]
        .into_iter()
        .map(|(state, at)| (state.to_owned(), at))
        .collect();

        assert_eq!(state_at(&timestamps, 99), None);
        assert_eq!(state_at(&timestamps, 100), Some("SCHEDULED"));
        assert_eq!(
            bar_states(&timestamps, 0, 400, 4),
            [None, Some("RUNNING"), Some("FINISHED"), Some("FINISHED")]
        );
        assert!(bar_states(&timestamps, 100, 100, 0).is_empty());
    }
}
