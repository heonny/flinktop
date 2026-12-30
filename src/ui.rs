mod actions;
mod advice;
mod analysis;
mod checkpoint_detail;
mod checkpoints;
mod clock;
mod cluster;
mod diagnosis;
mod drilldown;
mod exceptions;
mod fields;
mod flamegraph;
mod graph;
pub mod hits;
mod investigation;
mod job;
mod metrics;
mod node;
mod start;
mod vertex;

pub use graph::{Direction, GraphView, step as graph_step};

use std::time::{SystemTime, UNIX_EPOCH};

use ratatui::Frame;
use ratatui::layout::{Constraint, Flex, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState, Tabs, Wrap};

use crate::analysis::Analysis;
use crate::api::{
    ClusterConfig, ClusterOverview, Job, JobDetail, JobSection, LoadedPanel, MetricChoice,
    Snapshot, Vertex, VertexTab, Watch, WatchedJob,
};
use crate::diagnosis::{BACKPRESSURE_HIGH, BACKPRESSURE_LOW, BUSY_HIGH, Diagnosis};
use crate::node::NodeBody;
use crate::{App, CheckpointTab, Lang, View, watched_for};
use advice::Current;
use clock::Clock;
use hits::Hit;
use ratatui::crossterm::event::KeyCode;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// Secondary text such as labels, ids and key hints. ANSI "bright black" comes from the
/// terminal theme and nearly matches the background in some dark themes. Color 246 of
/// the 256-color palette is #949494 unless a theme overrides it, about 4.5:1 against a
/// #2b2f36 background and 3:1 against white.
const MUTED: Color = Color::Indexed(246);

pub fn draw(frame: &mut Frame, app: &mut App) {
    hits::clear();
    let [header, body, status] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Fill(1),
        Constraint::Length(1),
    ])
    .areas(frame.area());

    frame.render_widget(header_line(app), header);
    let target = app.target();
    let reports = match (&app.view, &app.desk) {
        (View::JobDetail(watch), Some(desk)) => desk.shown_for(&watch.jid),
        _ => [None, None],
    };
    if app.started.is_some() || app.snapshot.is_none() {
        start::render(frame, body, app);
        frame.render_widget(status_line(app), status);
        return;
    }
    let mut body = body;
    for report in reports.into_iter().flatten() {
        let (report, rows) = actions::report(report, target.as_ref(), body.width);
        let area;
        [body, area] =
            Layout::vertical([Constraint::Fill(1), Constraint::Length(rows)]).areas(body);
        frame.render_widget(report, area);
    }
    if let View::Node(view) = &mut app.view {
        let config = app.snapshot.as_ref().and_then(loaded_config);
        node::render(frame, body, view, Clock::of(config));
        render_status(frame, status, status_line(app));
        return;
    }
    match (&app.view, &app.snapshot) {
        (_, None) => unreachable!("the start screen is drawn above"),
        (View::Jobs, Some(snapshot)) => {
            let content = cluster_tabs(frame, body, 0, &app.analysis);
            let [line_area, table_area] =
                Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(content);
            if let Some(job) = app.selected_job() {
                let width = line_area.width.into();
                let line = diagnosis::job_line(job, app.scan_of(job), app.lang, width);
                frame.render_widget(line, line_area);
            }
            let cells = snapshot
                .jobs
                .iter()
                .map(|job| diagnosis::job_cell(job, app.scan_of(job)))
                .collect();
            let table = jobs_table(&snapshot.jobs, cells, table_area);
            frame.render_stateful_widget(table, table_area, &mut app.table);
            record_rows(table_area, &app.table, snapshot.jobs.len());
        }
        (View::Cluster, Some(snapshot)) => {
            let config = loaded_config(snapshot);
            let content = cluster_tabs(frame, body, 1, &app.analysis);
            match &snapshot.nodes {
                Some(Ok(nodes)) => cluster::render(
                    frame,
                    content,
                    nodes,
                    config,
                    (&app.cluster_diagnosis, app.lang),
                    &mut app.cluster_table,
                    &mut app.panel_scroll,
                ),
                Some(Err(error)) => frame.render_widget(
                    message(format!("Could not load TaskManagers: {error}").red()),
                    content,
                ),
                None => frame.render_widget(message("Loading the cluster..."), content),
            }
        }
        (View::Analysis, Some(_)) => {
            let content = cluster_tabs(frame, body, 2, &app.analysis);
            if let Some(investigation) = app
                .investigation
                .as_ref()
                .filter(|_| app.shows_investigation)
            {
                investigation::render(
                    frame,
                    content,
                    investigation,
                    app.lang,
                    &mut app.panel_scroll,
                );
                render_status(frame, status, status_line(app));
                return;
            }
            analysis::render(
                frame,
                content,
                &app.analysis,
                app.lang,
                &mut app.analysis_table,
                &mut app.panel_scroll,
            );
        }
        (View::JobDetail(watch), Some(snapshot)) => match watched_for(&app.view, Some(snapshot)) {
            Some(watched) => render_job_detail(
                frame,
                body,
                watched,
                (app.diagnosis.as_ref(), loaded_config(snapshot), app.lang),
                (
                    vertex::PanelView {
                        tab: app.vertex_tab,
                        filter: metrics::Filter {
                            applied: &app.metric_choice,
                            typing: app.metric_input.as_ref().map(|typed| typed.text.as_str()),
                        },
                        history: &app.metric_history,
                        flame_mode: app.flame_mode,
                        clock: Clock::of(loaded_config(snapshot)),
                    },
                    app.checkpoint_tab,
                ),
                (&mut app.detail_table, &mut app.graph),
                &mut app.panel_scroll,
            ),
            None => frame.render_widget(message(format!("Loading job {}...", watch.jid)), body),
        },
        (View::Node(_), Some(_)) => unreachable!("drawn above"),
    }
    if let Some(desk) = &mut app.desk
        && let Some(dialog) = &desk.dialog
    {
        desk.is_dialog_complete = actions::render(frame, body, dialog, &app.url);
    }
    render_status(frame, status, status_line(app));
}

fn loaded_config(snapshot: &Snapshot) -> Option<&ClusterConfig> {
    snapshot.config.as_deref()
}

/// Tabs over the cluster-wide views; returns the area left for the selected one.
fn cluster_tabs(frame: &mut Frame, area: Rect, selected: usize, analysis: &Analysis) -> Rect {
    let [tabs, content] =
        Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(area);
    let titles = [
        Line::from(" Jobs "),
        Line::from(" Cluster "),
        analysis::tab_title(analysis),
    ];
    record_tabs(tabs, titles.iter().map(Line::width), (1, 1), Hit::View);
    frame.render_widget(
        Tabs::new(titles)
            .select(selected)
            .highlight_style(Style::new().add_modifier(Modifier::REVERSED)),
        tabs,
    );
    content
}

fn message<'a>(text: impl Into<Line<'a>>) -> Paragraph<'a> {
    Paragraph::new(text.into())
        .wrap(Wrap { trim: true })
        .block(Block::bordered())
}

fn render_job_detail(
    frame: &mut Frame,
    area: Rect,
    watched: &WatchedJob,
    (diagnosis, config, lang): (Option<&Diagnosis>, Option<&ClusterConfig>, Lang),
    (vertex_view, checkpoint_tab): (vertex::PanelView, CheckpointTab),
    (selection, graph): (&mut TableState, &mut GraphView),
    panel_scroll: &mut Scroll,
) {
    let loaded = match &watched.loaded {
        Ok(loaded) => loaded,
        Err(error) => {
            let text = format!("Could not load job {}: {error}", watched.watch.jid);
            frame.render_widget(message(text.red()), area);
            return;
        }
    };
    let detail = &loaded.detail;
    let [info, tabs, content] = Layout::vertical([
        Constraint::Length(if diagnosis.is_some() { 4 } else { 3 }),
        Constraint::Length(1),
        Constraint::Fill(1),
    ])
    .areas(area);

    let info_line = Line::from(vec![
        Span::styled(detail.state.as_str(), state_style(&detail.state)),
        format!("  duration {}", format_duration(detail.duration)).into(),
        format!("  job id {}", detail.jid).fg(MUTED),
    ]);
    let mut info_lines = vec![info_line];
    if let Some(diagnosis) = diagnosis {
        let width = usize::from(info.width.saturating_sub(2));
        info_lines.push(diagnosis::summary_line(diagnosis, lang, width));
    }
    let title = format!(" {} ", detail.name);
    frame.render_widget(
        Paragraph::new(info_lines).block(Block::bordered().title(title)),
        info,
    );

    let section = watched.watch.section;
    let tab_index = match section {
        JobSection::Vertices => 0,
        JobSection::Checkpoints | JobSection::CheckpointDetail(_) => 1,
        JobSection::Exceptions => 2,
        JobSection::Diagnosis => 3,
        JobSection::Configuration
        | JobSection::Accumulators
        | JobSection::Graph
        | JobSection::Skew => 4,
    };
    let titles = [
        Line::from(" 1 Vertices "),
        Line::from(" 2 Checkpoints "),
        Line::from(" 3 Exceptions "),
        diagnosis::tab_title(diagnosis),
        Line::from(" 5 Job "),
    ];
    record_tabs(tabs, titles.iter().map(Line::width), (1, 1), number_key);
    frame.render_widget(
        Tabs::new(titles)
            .select(tab_index)
            .highlight_style(Style::new().add_modifier(Modifier::REVERSED)),
        tabs,
    );

    match section {
        JobSection::Vertices => {
            let panel = (vertex_view, loaded.panel.as_ref());
            let job = (detail, diagnosis);
            render_vertices(frame, content, job, panel, selection, panel_scroll);
        }
        JobSection::Checkpoints => match &loaded.checkpoints {
            Some(Ok(checkpoints)) => checkpoints::render(
                frame,
                content,
                checkpoints,
                (checkpoint_tab, Clock::of(config)),
                selection,
                panel_scroll,
            ),
            Some(Err(error)) => frame.render_widget(
                message(format!("Could not load checkpoints: {error}").red()),
                content,
            ),
            None => frame.render_widget(message("Loading..."), content),
        },
        JobSection::CheckpointDetail(id) => match &loaded.checkpoint {
            Some(Ok(checkpoint)) => checkpoint_detail::render(
                frame,
                content,
                (checkpoint, detail, Clock::of(config)),
                loaded.panel.as_ref(),
                selection,
                panel_scroll,
            ),
            Some(Err(error)) => frame.render_widget(
                message(format!("Could not load checkpoint #{id}: {error}").red()),
                content,
            ),
            None => frame.render_widget(message("Loading..."), content),
        },
        JobSection::Exceptions => match &loaded.exceptions {
            Some(Ok(exceptions)) => {
                let clock = Clock::of(config);
                let history = &exceptions.history;
                exceptions::render(frame, content, (history, clock), selection, panel_scroll)
            }
            Some(Err(error)) => frame.render_widget(
                message(format!("Could not load exceptions: {error}").red()),
                content,
            ),
            None => frame.render_widget(message("Loading..."), content),
        },
        JobSection::Graph => {
            let title = job::tab_bar(section, content);
            let job = (detail, diagnosis);
            let selected = (vertex_view.clock, selection.selected());
            graph::render(frame, content, title, job, selected, (graph, panel_scroll));
        }
        JobSection::Configuration | JobSection::Accumulators | JobSection::Skew => match &loaded
            .page
        {
            Some(Ok(page)) => job::render(frame, content, (page, detail), section, panel_scroll),
            Some(Err(error)) => {
                let text = format!("Could not load this page: {error}");
                frame.render_widget(message(text.red()), content);
            }
            None => frame.render_widget(message("Loading..."), content),
        },
        JobSection::Diagnosis => {
            let current = Current {
                cluster: config,
                job: match &loaded.checkpoints {
                    Some(Ok(checkpoints)) => Some(&checkpoints.config),
                    _ => None,
                },
                taskmanagers: config.map_or(&[], |config| &config.taskmanagers),
            };
            diagnosis::render(frame, content, diagnosis, (current, lang), panel_scroll);
        }
    }
}

/// Table rows are cut to one line; the panel under the table shows the selected vertex
/// in detail: its operator tree in place of the chained name, and every input. Its
/// other tabs show what the poller loads for that vertex.
fn render_vertices(
    frame: &mut Frame,
    area: Rect,
    (detail, diagnosis): (&JobDetail, Option<&Diagnosis>),
    (view, panel): (vertex::PanelView, Option<&LoadedPanel>),
    selection: &mut TableState,
    panel_scroll: &mut Scroll,
) {
    let selected = selection
        .selected()
        .and_then(|row| detail.vertices.get(row));
    // Half the area whatever the tab or vertex shows, so neither the table nor the
    // panel jumps when the tab changes, the selection moves or a tab's rows load.
    let [table_area, panel_area] = Layout::vertical([Constraint::Fill(1); 2]).areas(area);
    let table = vertices_table(detail, diagnosis, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    record_rows(table_area, selection, detail.vertices.len());
    vertex::render_panel(
        frame,
        panel_area,
        detail,
        selected,
        view,
        panel,
        panel_scroll,
    );
}

/// Tabs in the title of the panel that takes `area`, switched with `[` and `]` or a
/// click.
fn panel_tabs<'a>(area: Rect, prefix: String, tabs: &[(&'static str, bool, Hit)]) -> Line<'a> {
    // After the corner of the frame.
    let mut x = area
        .x
        .saturating_add(1)
        .saturating_add(width_of(prefix.as_str()));
    let mut spans = vec![Span::raw(prefix)];
    for (index, (title, is_selected, target)) in tabs.iter().enumerate() {
        // A line between two tabs in place of the space: the row has no cell to spare.
        if index > 0 {
            spans.pop();
            spans.push(Span::raw("│"));
        }
        let width = width_of(title);
        // A panel without room has no title to click on.
        if area.height > 0 && x.saturating_add(width) < area.right() {
            hits::record(Rect::new(x, area.y, width, 1), *target);
        }
        x = x.saturating_add(width + 1);
        spans.push(if *is_selected {
            title.reversed()
        } else {
            title.fg(MUTED)
        });
        spans.push(Span::raw(" "));
    }
    Line::from(spans)
}

fn width_of(text: &str) -> u16 {
    u16::try_from(text.width()).unwrap_or(u16::MAX)
}

/// The key of the tab at that place of a numbered row of tabs.
fn number_key(index: usize) -> Hit {
    let digit = u32::try_from(index + 1)
        .ok()
        .and_then(|n| char::from_digit(n, 10));
    Hit::Key(KeyCode::Char(digit.unwrap_or('1')))
}

/// Says where the tabs are that a `Tabs` widget draws in `area` from titles of these
/// widths, with `padding` cells on each side of a title and `divider` between two.
fn record_tabs(
    area: Rect,
    widths: impl Iterator<Item = usize>,
    (padding, divider): (u16, u16),
    target: impl Fn(usize) -> Hit,
) {
    let mut x = area.x;
    for (index, width) in widths.enumerate() {
        let width = u16::try_from(width)
            .unwrap_or(u16::MAX)
            .saturating_add(2 * padding);
        if x.saturating_add(width) > area.right() {
            break;
        }
        hits::record(Rect::new(x, area.y, width, 1), target(index));
        x = x.saturating_add(width).saturating_add(divider);
    }
}

/// Says where the rows are of a table with a frame and a header that was just drawn in
/// `area`, `count` rows long.
fn record_rows(area: Rect, state: &TableState, count: usize) {
    let inner = Block::bordered().inner(area);
    hits::record(inner, Hit::Rows);
    let lines = (inner.y.saturating_add(1)..inner.bottom()).zip(state.offset()..count);
    for (y, row) in lines {
        hits::record(Rect::new(inner.x, y, inner.width, 1), Hit::Row(row));
    }
}

fn vertex_label(detail: &JobDetail, vertex_id: &str) -> String {
    detail
        .vertex_number(vertex_id)
        .map_or_else(|| "?".to_owned(), |n| n.to_string())
}

/// A bottleneck turns every vertex before it red as well, so once one is found only its
/// own row keeps the strong color and the rows waiting for it are toned down.
fn vertices_table<'a>(
    detail: &'a JobDetail,
    diagnosis: Option<&Diagnosis>,
    area: Rect,
) -> Table<'a> {
    let widths = [
        Constraint::Length(4),
        Constraint::Length(12),
        Constraint::Fill(1),
        Constraint::Length(20),
        Constraint::Length(4),
        Constraint::Length(5),
        Constraint::Length(5),
        Constraint::Length(8),
        Constraint::Length(8),
    ];
    let columns = column_widths(area, &widths);
    let rows = detail.vertices.iter().enumerate().map(|(i, vertex)| {
        let load = vertex.load.as_ref();
        let number = i + 1;
        let cause = diagnosis.and_then(|d| d.bottleneck_at(number));
        let is_waiting = diagnosis.is_some_and(|d| d.is_waiting(number));
        let backpressure_style = if is_waiting {
            waiting_style
        } else {
            backpressure_style
        };
        let cells = [
            match cause {
                Some(finding) => Span::styled(
                    format!("●{number}"),
                    diagnosis::severity_style(finding.severity()),
                ),
                None => Span::raw(number.to_string()),
            },
            Span::styled(vertex.status.as_str(), state_style(&vertex.status)),
            Span::raw(vertex.name.as_str()),
            Span::raw(inputs_cell(detail, vertex)),
            Span::raw(vertex.parallelism.to_string()),
            ratio_span(load.and_then(|l| l.busy_ratio), busy_style),
            ratio_span(load.and_then(|l| l.backpressured_ratio), backpressure_style),
            Span::raw(format_rate(load.and_then(|l| l.records_in_per_sec))),
            Span::raw(format_rate(load.and_then(|l| l.records_out_per_sec))),
        ];
        fitted_row(cells, &columns)
    });
    let header = [
        "#", "STATUS", "NAME", "INPUT", "PAR", "BUSY", "BP", "IN/s", "OUT/s",
    ];
    Table::new(rows, widths)
        .header(Row::new(header).bold())
        .block(Block::bordered().title(format!(" Vertices ({}) ", detail.vertices.len())))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

/// The inputs of a vertex by number, each with how its records are distributed.
fn inputs_cell(detail: &JobDetail, vertex: &Vertex) -> String {
    let inputs: Vec<String> = detail
        .inputs_of(&vertex.id)
        .iter()
        .map(|input| {
            let strategy = abbreviate_ship_strategy(&input.ship_strategy);
            format!("{} {strategy}", vertex_label(detail, &input.id))
        })
        .collect();
    if inputs.is_empty() {
        "-".to_owned()
    } else {
        inputs.join(", ")
    }
}

/// The latest values that fit in `width`, one character each. Zero is the baseline, so a
/// small wobble of a large value does not look like a swing.
pub fn sparkline(values: &[f64], width: usize) -> String {
    let shown = &values[values.len().saturating_sub(width)..];
    let highest = shown.iter().copied().fold(0.0, f64::max);
    bars(shown, 0.0, highest)
}

/// One character per value, from the lowest bar at `low` to the full one at `high`.
pub fn bars(values: &[f64], low: f64, high: f64) -> String {
    const LEVELS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let level = |value: &f64| {
        if high <= low {
            return LEVELS[0];
        }
        let step = ((value - low).max(0.0) / (high - low) * (LEVELS.len() - 1) as f64).round();
        LEVELS[(step as usize).min(LEVELS.len() - 1)]
    };
    values.iter().map(level).collect()
}

/// The first row a panel shows, and how many fitted when it was last drawn.
#[derive(Default)]
pub struct Scroll {
    pub top: u16,
    visible: u16,
}

impl Scroll {
    pub fn by(&mut self, rows: i16) {
        self.top = self.top.saturating_add_signed(rows);
    }

    /// One row stays in sight.
    pub fn page(&mut self, pages: i16) {
        let page = self.visible.saturating_sub(1).max(1);
        self.by(pages.saturating_mul(page.try_into().unwrap_or(i16::MAX)));
    }
}

/// Clamps `scroll` so repeated PageDown presses cannot run past the end, and returns
/// the title text saying which rows are on screen, or `None` when all of them fit.
fn clamp_scroll(scroll: &mut Scroll, rows: u16, visible: u16) -> Option<String> {
    let max_scroll = rows.saturating_sub(visible);
    scroll.top = scroll.top.min(max_scroll);
    scroll.visible = visible;
    let last = (scroll.top + visible).min(rows);
    (max_scroll > 0).then(|| format!("lines {}-{last} of {rows}, PgUp/PgDn ", scroll.top + 1))
}

fn ratio_span(ratio: Option<f64>, style: fn(f64) -> Style) -> Span<'static> {
    match ratio {
        Some(r) => Span::styled(format!("{:.0}%", r * 100.0), style(r)),
        None => Span::raw("-"),
    }
}

fn busy_style(ratio: f64) -> Style {
    match ratio {
        r if r >= BUSY_HIGH => Style::new().red().bold(),
        r if r >= 0.5 => Style::new().yellow(),
        _ => Style::new(),
    }
}

/// Same grading as Flink's back pressure docs: up to 10% OK, up to 50% LOW, above HIGH.
fn backpressure_style(ratio: f64) -> Style {
    match ratio {
        r if r > BACKPRESSURE_HIGH => Style::new().red().bold(),
        r if r > BACKPRESSURE_LOW => Style::new().yellow(),
        _ => Style::new(),
    }
}

fn waiting_style(_: f64) -> Style {
    Style::new().yellow()
}

/// Short enough that a vertex fed by two inputs ("1 BCAST, 2 REBAL") fits the column.
fn abbreviate_ship_strategy(strategy: &str) -> &str {
    match strategy {
        "FORWARD" => "FWD",
        "REBALANCE" => "REBAL",
        "BROADCAST" => "BCAST",
        other => other,
    }
}

fn format_rate(per_sec: Option<f64>) -> String {
    match per_sec {
        None => "-".into(),
        Some(v) if v < 1_000.0 => format!("{v:.0}"),
        Some(v) if v < 1_000_000.0 => format!("{:.1}k", v / 1_000.0),
        Some(v) => format!("{:.1}M", v / 1_000_000.0),
    }
}

fn header_line(app: &App) -> Line<'static> {
    let mut spans = vec![" flinktop ".bold().reversed()];
    if app.desk.is_some() {
        spans.push(" ACTIONS ON ".bold().white().on_red());
    }
    spans.push(format!(" {}", app.url).into());
    if let Some(snapshot) = &app.snapshot {
        spans.extend(cluster_spans(&snapshot.cluster));
    }
    Line::from(spans)
}

fn cluster_spans(c: &ClusterOverview) -> Vec<Span<'static>> {
    let failed = format!("{} failed", c.jobs_failed);
    vec![
        format!("  Flink {}", c.flink_version).into(),
        format!("  TM {}", c.taskmanagers).into(),
        format!("  slots {}/{} free", c.slots_available, c.slots_total).into(),
        format!("  jobs {} running", c.jobs_running).green(),
        format!(" {} finished", c.jobs_finished).into(),
        format!(" {} canceled ", c.jobs_cancelled).into(),
        if c.jobs_failed > 0 {
            failed.red().bold()
        } else {
            failed.into()
        },
    ]
}

fn jobs_table<'a>(jobs: &'a [Job], diagnoses: Vec<Span<'a>>, area: Rect) -> Table<'a> {
    let widths = [
        Constraint::Length(4),
        Constraint::Length(12),
        Constraint::Fill(1),
        Constraint::Length(10),
        Constraint::Length(7),
        Constraint::Length(32),
    ];
    let columns = column_widths(area, &widths);
    let rows = jobs.iter().zip(diagnoses).map(|(job, diagnosis)| {
        let cells = [
            diagnosis,
            Span::styled(job.state.as_str(), state_style(&job.state)),
            Span::raw(job.name.as_str()),
            Span::raw(format_duration(job.duration)),
            Span::raw(format!("{}/{}", job.tasks.running, job.tasks.total)),
            Span::raw(job.jid.as_str()).fg(MUTED),
        ];
        fitted_row(cells, &columns)
    });
    Table::new(rows, widths)
        .header(Row::new(["DIAG", "STATE", "NAME", "DURATION", "TASKS", "JOB ID"]).bold())
        .block(Block::bordered().title(format!(" Jobs ({}) ", jobs.len())))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

/// The widths `Table` will give each column inside a bordered block: same constraints,
/// and its defaults of `Flex::Start`, spacing 1 and no highlight symbol. Setting a
/// highlight symbol or column spacing on a table would need the same change here.
fn column_widths(table_area: Rect, constraints: &[Constraint]) -> Vec<u16> {
    let inner = Block::bordered().inner(table_area);
    Layout::horizontal(constraints.iter().copied())
        .flex(Flex::Start)
        .spacing(1)
        .split(inner)
        .iter()
        .map(|column| column.width)
        .collect()
}

/// A row whose cells end in "…" where they do not fit, instead of the table cutting
/// them silently. The full text stays reachable: a job's name is the title of its
/// detail view, and the vertex and checkpoint tables have a panel for the selected row.
fn fitted_row<'a>(cells: impl IntoIterator<Item = Span<'a>>, widths: &[u16]) -> Row<'a> {
    Row::new(
        cells
            .into_iter()
            .zip(widths)
            .map(|(cell, &width)| ellipsize(cell, usize::from(width))),
    )
}

fn ellipsize(span: Span<'_>, width: usize) -> Span<'_> {
    // Summed per char, the same measure as the cut below; a whole-string width can
    // differ by one for emoji sequences and let a "fitting" cell overflow.
    let char_width = |ch: char| ch.width().unwrap_or(0);
    if span.content.chars().map(char_width).sum::<usize>() <= width {
        return span;
    }
    if width == 0 {
        return Span::styled("", span.style);
    }
    let budget = width - 1;
    let mut used = 0;
    let mut end = 0;
    for (index, ch) in span.content.char_indices() {
        let ch_width = char_width(ch);
        if used + ch_width > budget {
            break;
        }
        used += ch_width;
        end = index + ch.len_utf8();
    }
    Span::styled(format!("{}…", &span.content[..end]), span.style)
}

/// The version gives way where there is no room, as the keys and errors are needed more.
fn render_status(frame: &mut Frame, area: Rect, line: Line) {
    const VERSION: &str = concat!("v", env!("CARGO_PKG_VERSION"), " ");
    let has_room = line.width() + VERSION.len() <= area.width.into();
    frame.render_widget(line, area);
    if has_room {
        frame.render_widget(Line::from(VERSION.fg(MUTED)).right_aligned(), area);
    }
}

fn status_line(app: &App) -> Line<'_> {
    if app.desk.as_ref().is_some_and(|desk| desk.is_quitting) {
        let text = " An action is not over; quitting does not stop it. q again to quit ";
        return Line::from(text.yellow().bold());
    }
    let keys = match &app.view {
        View::Jobs => " q quit  j/k move  enter open  tab next view  r refresh ",
        View::Cluster => " esc back  tab next view  j/k move  enter logs  pgup/pgdn panel  q quit  r refresh ",
        View::Analysis if app.shows_investigation => match &app.investigation {
            Some(i) if i.is_running() => " esc stop  tab next view  enter open  pgup/pgdn scroll  q quit ",
            _ => " esc back  tab next view  enter open  a look again  pgup/pgdn scroll  q quit ",
        },
        View::Analysis if app.investigation_plan().is_some() => " esc back  tab next view  j/k move  a find the cause  enter more  pgup/pgdn panel  q quit  r refresh ",
        View::Analysis => " esc back  tab next view  j/k move  enter more  pgup/pgdn panel  q quit  r refresh ",
        View::Node(view) => match view.body {
            NodeBody::Files(..) => " esc back  tab/number tab  j/k move  enter open  r reload  q quit ",
            NodeBody::Text { .. } if view.tab.can_follow() => {
                " esc back  tab/number tab  j/k pgup/pgdn g/G scroll  / search  n/N next  f follow  r reload  q quit "
            }
            NodeBody::Text { .. } => {
                " esc back  tab/number tab  j/k pgup/pgdn scroll  / search  n/N next  r reload  q quit "
            }
            NodeBody::Loading | NodeBody::Failed(_) => " esc back  tab/number tab  r reload  q quit ",
        },
        View::JobDetail(Watch {
            section: JobSection::Checkpoints,
            ..
        }) => match app.checkpoint_tab {
            CheckpointTab::History => {
                " esc back  tab section  j/k move  enter open  [ ] config  q quit  r refresh "
            }
            CheckpointTab::Configuration => {
                " esc back  tab section  j/k pgup/pgdn scroll  [ ] history  q quit  r refresh "
            }
        },
        View::JobDetail(Watch {
            section: JobSection::Vertices,
            ..
        }) => match (app.vertex_tab, &app.metric_input) {
            (VertexTab::Metrics, Some(_)) => {
                " type words of a name  enter keep  esc undo "
            }
            (VertexTab::Metrics, None) if app.metric_choice != MetricChoice::Usual => {
                " esc usual metrics  j/k move  [ ] panel tab  / filter  m usual, custom, all  pgup/pgdn panel  q quit  r refresh "
            }
            (VertexTab::Metrics, None) => {
                " esc back  j/k move  [ ] panel tab  / filter  m usual, custom, all  pgup/pgdn panel  q quit  r refresh "
            }
            (VertexTab::FlameGraph, _) => {
                " esc back  j/k move  [ ] panel tab  m mode  pgup/pgdn panel  q quit  r refresh "
            }
            _ => {
                " esc back  tab section  j/k move  [ ] panel tab  pgup/pgdn panel  g graph  q quit  r refresh "
            }
        },
        View::JobDetail(Watch {
            section: JobSection::Diagnosis,
            ..
        }) => " esc back  tab section  j/k pgup/pgdn scroll  g graph  q quit  r refresh ",
        View::JobDetail(Watch {
            section: JobSection::Graph,
            ..
        }) if app.graph.has_cards() => {
            " esc back  arrows/hjkl move  enter vertex  m list  f flow  [ ] page  pgup/pgdn panel  q quit  r refresh "
        }
        View::JobDetail(Watch {
            section: JobSection::Graph,
            ..
        }) => " esc back  tab section  j/k pgup/pgdn scroll  m cards  [ ] page  q quit  r refresh ",
        View::JobDetail(Watch {
            section: JobSection::Configuration | JobSection::Accumulators | JobSection::Skew,
            ..
        }) => " esc back  tab section  j/k pgup/pgdn scroll  [ ] page  g graph  q quit  r refresh ",
        View::JobDetail(_) => {
            " esc back  tab section  j/k move  pgup/pgdn panel  g graph  q quit  r refresh "
        }
    }
    .fg(MUTED);
    let actions = match (&app.view, &app.desk) {
        (View::JobDetail(_), Some(_)) => " x actions",
        _ => "",
    };
    match (&app.last_error, app.last_update) {
        (Some(error), Some(at)) => Line::from(vec![
            format!(" ERROR {error} (data is {}s old) ", at.elapsed().as_secs()).red(),
            actions.into(),
            keys,
        ]),
        (Some(error), None) => Line::from(vec![format!(" ERROR {error} ").red(), keys]),
        (None, Some(at)) => Line::from(vec![
            format!(" updated {}s ago ", at.elapsed().as_secs()).into(),
            actions.into(),
            keys,
        ]),
        (None, None) => Line::from(keys),
    }
}

fn state_style(state: &str) -> Style {
    let color = match state {
        "RUNNING" => Color::Green,
        "FAILED" | "FAILING" => Color::Red,
        "RESTARTING" | "INITIALIZING" | "CREATED" | "RECONCILING" => Color::Yellow,
        "FINISHED" => Color::Blue,
        "CANCELED" | "CANCELLING" | "SUSPENDED" => MUTED,
        _ => Color::Reset,
    };
    Style::new().fg(color)
}

fn progress_bar(done: u64, total: u64, width: usize) -> String {
    let filled = (u128::from(done.min(total)) * width as u128)
        .checked_div(u128::from(total))
        .and_then(|filled| usize::try_from(filled).ok())
        .unwrap_or(0);
    "█".repeat(filled) + &"░".repeat(width - filled)
}

/// Short spans such as checkpoint durations, where seconds would round to zero.
pub fn format_millis(ms: i64) -> String {
    match ms {
        ms if ms < 0 => "-".into(),
        ms if ms < 1_000 => format!("{ms}ms"),
        ms if ms < 60_000 => format!("{:.1}s", ms as f64 / 1_000.0),
        ms => format_duration(ms),
    }
}

pub fn format_ago(epoch_ms: i64) -> String {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    if epoch_ms <= 0 {
        return "-".into();
    }
    format!("{} ago", format_duration((now_ms - epoch_ms).max(0)))
}

pub fn format_bytes(bytes: i64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    if bytes < 0 {
        return "-".into();
    }
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

pub fn format_count(count: i64) -> String {
    let digits = count.unsigned_abs().to_string();
    let mut grouped = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    if count < 0 {
        format!("-{grouped}")
    } else {
        grouped
    }
}

fn format_duration(ms: i64) -> String {
    if ms < 0 {
        return "-".into();
    }
    let secs = ms / 1000;
    let (d, h, m, s) = (secs / 86_400, secs / 3600 % 24, secs / 60 % 60, secs % 60);
    match (d, h, m) {
        (0, 0, 0) => format!("{s}s"),
        (0, 0, _) => format!("{m}m {s:02}s"),
        (0, _, _) => format!("{h}h {m:02}m"),
        _ => format!("{d}d {h:02}h"),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Scroll, clamp_scroll, ellipsize, format_bytes, format_count, format_duration,
        format_millis, format_rate, progress_bar, render_status, sparkline,
    };
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::text::Span;

    #[test]
    fn the_version_never_covers_the_keys() {
        let version = concat!("v", env!("CARGO_PKG_VERSION"), " ");
        let keys = " q quit ";
        let shown = |width| {
            let mut terminal = Terminal::new(TestBackend::new(width as u16, 1)).unwrap();
            terminal
                .draw(|frame| render_status(frame, frame.area(), keys.into()))
                .unwrap();
            terminal.backend().to_string()
        };
        let fits = keys.len() + version.len();
        assert!(shown(fits).contains(&format!("{keys}{version}")));
        assert!(shown(fits - 1).contains(keys));
        assert!(!shown(fits - 1).contains('v'));
    }

    #[test]
    fn a_page_is_as_high_as_the_panel() {
        let mut scroll = Scroll::default();
        clamp_scroll(&mut scroll, 1000, 40);
        scroll.page(1);
        assert_eq!(scroll.top, 39);
        scroll.page(-2);
        assert_eq!(scroll.top, 0);
        (0..30).for_each(|_| scroll.page(1));
        let range = clamp_scroll(&mut scroll, 1000, 40);
        assert_eq!(range.unwrap(), "lines 961-1000 of 1000, PgUp/PgDn ");
    }

    #[test]
    fn formats_duration_with_two_most_significant_units() {
        assert_eq!(format_duration(-1), "-");
        assert_eq!(format_duration(5_400), "5s");
        assert_eq!(format_duration(125_000), "2m 05s");
        assert_eq!(format_duration(3_723_000), "1h 02m");
        assert_eq!(format_duration(90_061_000), "1d 01h");
    }

    #[test]
    fn a_sparkline_starts_at_zero_and_shows_the_latest_values() {
        assert_eq!(sparkline(&[9.0, 0.0, 50.0, 100.0], 3), "▁▅█");
        assert_eq!(sparkline(&[100.0, 99.0], 10), "██");
        assert_eq!(sparkline(&[0.0, -5.0], 10), "▁▁");
        assert_eq!(sparkline(&[], 10), "");
        assert_eq!(sparkline(&[1.0], 0), "");
    }

    #[test]
    fn formats_rate_with_unit_suffix() {
        assert_eq!(format_rate(None), "-");
        assert_eq!(format_rate(Some(341.4)), "341");
        assert_eq!(format_rate(Some(8_420.0)), "8.4k");
        assert_eq!(format_rate(Some(2_500_000.0)), "2.5M");
    }

    #[test]
    fn ellipsizes_by_display_width() {
        let cut = |text: &'static str, width| ellipsize(Span::raw(text), width).content;

        assert_eq!(cut("Source", 6), "Source");
        assert_eq!(cut("Source: Kafka", 8), "Source:…");
        assert_eq!(cut("작업이름", 5), "작업…");
        assert_eq!(cut("abc", 0), "");
    }

    #[test]
    fn formats_millis_and_bytes() {
        assert_eq!(format_millis(191), "191ms");
        assert_eq!(format_millis(2_982), "3.0s");
        assert_eq!(format_millis(600_000), "10m 00s");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(125_276), "122.3 KB");
        assert_eq!(format_bytes(3 * 1024 * 1024 * 1024), "3.0 GB");
        assert_eq!(format_count(0), "0");
        assert_eq!(format_count(6_559), "6,559");
        assert_eq!(format_count(20_382_465), "20,382,465");
    }

    #[test]
    fn the_bar_is_full_only_when_all_is_done() {
        assert_eq!(progress_bar(0, 2, 30), "░".repeat(30));
        assert_eq!(progress_bar(16, 32, 30), "█".repeat(15) + &"░".repeat(15));
        assert!(progress_bar(31, 32, 30).ends_with('░'));
        assert_eq!(progress_bar(32, 32, 30), "█".repeat(30));
    }
}
