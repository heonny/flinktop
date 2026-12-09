mod api;
mod node;
mod ui;
mod viewer;

use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use ratatui::DefaultTerminal;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::widgets::TableState;

use api::{
    CheckpointEntry, Client, ExceptionEntry, Focus, Job, JobSection, Node, PanelWatch, SectionData,
    Snapshot, Vertex, VertexTab, Watch, WatchedJob,
};
use node::{FetchRequest, Fetched, KeyOutcome, NodeView};

#[derive(Parser)]
#[command(version, about = "Terminal monitor for Apache Flink clusters")]
struct Args {
    /// JobManager REST endpoint
    #[arg(short, long, default_value = "http://localhost:8081")]
    url: String,

    /// Refresh interval in seconds
    #[arg(short, long, default_value_t = 2, value_parser = clap::value_parser!(u64).range(1..))]
    interval: u64,
}

type PollResult = Result<Snapshot, String>;

const PANEL_SCROLL_STEP: u16 = 5;

enum PollerCommand {
    RefreshNow,
    Focus(Focus),
}

pub enum View {
    Jobs,
    /// The JobManager in the first row, then the TaskManagers.
    Cluster,
    JobDetail(Watch),
    Node(Box<NodeView>),
}

/// Fetches of logs and thread dumps can take seconds on a large file; this bounds them
/// apart from the poller's timeout, which follows the refresh interval.
const NODE_FETCH_TIMEOUT: Duration = Duration::from_secs(60);

pub struct App {
    pub url: String,
    pub view: View,
    pub snapshot: Option<Snapshot>,
    pub last_error: Option<String>,
    pub last_update: Option<Instant>,
    pub table: TableState,
    pub cluster_table: TableState,
    /// Selection in whichever table the open detail section shows.
    pub detail_table: TableState,
    /// First visible line of the panel under the vertex table; back to the top whenever
    /// a key moves the panel to another vertex or tab.
    pub panel_scroll: u16,
    /// Tab of the panel under the vertex table; kept across jobs and sections.
    pub vertex_tab: VertexTab,
}

/// The latest snapshot can still carry the previously watched job or section until the
/// poller catches up with a view change, so match it against the current view.
pub fn watched_for<'a>(view: &View, snapshot: Option<&'a Snapshot>) -> Option<&'a WatchedJob> {
    let View::JobDetail(watch) = view else {
        return None;
    };
    snapshot?
        .watched
        .as_ref()
        .filter(|watched| &watched.watch == watch)
}

impl App {
    fn selected_job(&self) -> Option<&Job> {
        self.snapshot.as_ref()?.jobs.get(self.table.selected()?)
    }

    fn selected_node(&self) -> Option<Node> {
        let Some(Ok(nodes)) = &self.snapshot.as_ref()?.nodes else {
            return None;
        };
        match self.cluster_table.selected()? {
            0 => Some(Node::JobManager),
            row => nodes
                .taskmanagers
                .get(row - 1)
                .map(|tm| Node::TaskManager(tm.id.clone())),
        }
    }

    fn open(&mut self, watch: Watch) {
        self.detail_table.select(Some(0));
        self.panel_scroll = 0;
        self.view = View::JobDetail(watch);
    }

    /// What the poller should load for the current view and selection.
    fn focus(&self) -> Focus {
        match &self.view {
            View::Jobs | View::Node(_) => Focus::Overview,
            View::Cluster => Focus::Cluster,
            View::JobDetail(watch) => Focus::Job(watch.clone(), self.panel_watch()),
        }
    }

    /// The selected vertex is known only once the job has loaded, so this stays `None`
    /// until a snapshot carries the open job's vertices.
    fn panel_watch(&self) -> Option<PanelWatch> {
        if self.vertex_tab == VertexTab::Detail {
            return None;
        }
        let watched = watched_for(&self.view, self.snapshot.as_ref())?;
        if watched.watch.section != JobSection::Vertices {
            return None;
        }
        let vertices = &watched.loaded.as_ref().ok()?.detail.vertices;
        let vertex = vertices.get(self.detail_table.selected()?)?;
        Some(PanelWatch {
            vertex_id: vertex.id.clone(),
            tab: self.vertex_tab,
        })
    }

    fn apply(&mut self, result: PollResult) {
        match result {
            Ok(mut snapshot) => {
                let old_jobs = self.snapshot.as_ref().map_or(&[][..], |s| &s.jobs);
                let job_row =
                    follow_selection(self.table.selected(), old_jobs, &snapshot.jobs, |a, b| {
                        a.jid == b.jid
                    });
                self.table.select(job_row);
                if let Some(Ok(new)) = &snapshot.nodes {
                    let old = self.snapshot.as_ref().map_or(Vec::new(), cluster_ids);
                    let new = cluster_row_ids(new);
                    let selected = self.cluster_table.selected();
                    let row = follow_selection(selected, &old, &new, |a, b| a == b);
                    self.cluster_table.select(row);
                }
                let detail_row = self.detail_selection_after(&snapshot);
                self.detail_table.select(detail_row);
                // Only the Cluster view loads nodes; keeping the last list lets the
                // selection follow the same node when that view opens again.
                if snapshot.nodes.is_none() {
                    snapshot.nodes = self.snapshot.as_mut().and_then(|s| s.nodes.take());
                }
                self.snapshot = Some(snapshot);
                self.last_error = None;
                self.last_update = Some(Instant::now());
            }
            // Keep the previous snapshot on screen: a transient REST failure should not
            // blank out the last known state while someone is diagnosing the cluster.
            Err(error) => self.last_error = Some(error),
        }
    }

    fn detail_selection_after(&self, snapshot: &Snapshot) -> Option<usize> {
        let selected = self.detail_table.selected();
        let Some(new) = watched_for(&self.view, Some(snapshot)) else {
            return selected;
        };
        let old = watched_for(&self.view, self.snapshot.as_ref());
        let (old_rows, new_rows) = match new.watch.section {
            JobSection::Vertices => (vertex_ids(old), vertex_ids(Some(new))),
            JobSection::Checkpoints => (checkpoint_ids(old), checkpoint_ids(Some(new))),
            JobSection::Exceptions => (exception_ids(old), exception_ids(Some(new))),
        };
        // A failed refresh carries no rows; keep the selection for when data returns.
        if new_rows.is_empty() {
            return selected;
        }
        // Checkpoint row 0 sticks to the newest checkpoint, so the panel follows new
        // checkpoints as they land instead of drifting down with an old one.
        if new.watch.section == JobSection::Checkpoints && selected == Some(0) {
            return selected;
        }
        follow_selection(selected, &old_rows, &new_rows, |a, b| a == b)
    }
}

fn cluster_ids(snapshot: &Snapshot) -> Vec<Option<String>> {
    match &snapshot.nodes {
        Some(Ok(nodes)) => cluster_row_ids(nodes),
        _ => Vec::new(),
    }
}

/// Rows of the Cluster view: `None` for the JobManager, then each TaskManager's id.
fn cluster_row_ids(nodes: &api::ClusterNodes) -> Vec<Option<String>> {
    std::iter::once(None)
        .chain(nodes.taskmanagers.iter().map(|tm| Some(tm.id.clone())))
        .collect()
}

fn vertex_ids(watched: Option<&WatchedJob>) -> Vec<String> {
    let vertices: &[Vertex] = match watched.map(|w| &w.loaded) {
        Some(Ok(loaded)) => &loaded.detail.vertices,
        _ => &[],
    };
    vertices.iter().map(|v| v.id.clone()).collect()
}

fn checkpoint_ids(watched: Option<&WatchedJob>) -> Vec<String> {
    let history: &[CheckpointEntry] = match watched.map(|w| &w.loaded) {
        Some(Ok(loaded)) => match &loaded.section {
            SectionData::Checkpoints(Ok(checkpoints)) => &checkpoints.stats.history,
            _ => &[],
        },
        _ => &[],
    };
    history.iter().map(|entry| entry.id.to_string()).collect()
}

/// A failure has no id of its own; its time and task tell it apart from the others.
fn exception_ids(watched: Option<&WatchedJob>) -> Vec<String> {
    let entries: &[ExceptionEntry] = match watched.map(|w| &w.loaded) {
        Some(Ok(loaded)) => match &loaded.section {
            SectionData::Exceptions(Ok(exceptions)) => &exceptions.history.entries,
            _ => &[],
        },
        _ => &[],
    };
    entries
        .iter()
        .map(|entry| format!("{} {:?}", entry.timestamp, entry.task_name))
        .collect()
}

/// Rows move between refreshes (jobs re-sort, new checkpoints push older ones down), so
/// keep the same item selected; fall back to the same row when that item is gone.
fn follow_selection<T>(
    selected: Option<usize>,
    old: &[T],
    new: &[T],
    same: impl Fn(&T, &T) -> bool,
) -> Option<usize> {
    if let Some(item) = selected.and_then(|row| old.get(row))
        && let Some(row) = new.iter().position(|candidate| same(item, candidate))
    {
        return Some(row);
    }
    let last_row = new.len().checked_sub(1)?;
    Some(selected.unwrap_or(0).min(last_row))
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let interval = Duration::from_secs(args.interval);
    let client = Client::new(&args.url, interval.max(Duration::from_secs(5)));
    let (results, commands) = spawn_poller(client, interval);
    let (fetched, fetches) = node::spawn_fetcher(Client::new(&args.url, NODE_FETCH_TIMEOUT));

    let mut app = App {
        url: args.url,
        view: View::Jobs,
        snapshot: None,
        last_error: None,
        last_update: None,
        table: TableState::default(),
        cluster_table: TableState::default(),
        detail_table: TableState::default(),
        panel_scroll: 0,
        vertex_tab: VertexTab::Detail,
    };

    let mut terminal = ratatui::init();
    let channels = Channels {
        results,
        commands,
        fetched,
        fetches,
    };
    let outcome = run(&mut terminal, &mut app, &channels, interval);
    ratatui::restore();
    outcome
}

fn spawn_poller(
    client: Client,
    interval: Duration,
) -> (Receiver<PollResult>, Sender<PollerCommand>) {
    let (result_tx, result_rx) = mpsc::channel();
    let (command_tx, command_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut focus = Focus::Overview;
        loop {
            let result = client.snapshot(&focus).map_err(|e| format!("{e:#}"));
            if result_tx.send(result).is_err() {
                return;
            }
            let first = match command_rx.recv_timeout(interval) {
                Ok(command) => command,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return,
            };
            for command in std::iter::once(first).chain(command_rx.try_iter()) {
                if let PollerCommand::Focus(next) = command {
                    focus = next;
                }
            }
        }
    });
    (result_rx, command_tx)
}

struct Channels {
    results: Receiver<PollResult>,
    commands: Sender<PollerCommand>,
    fetched: Receiver<Fetched>,
    fetches: Sender<FetchRequest>,
}

fn run(
    terminal: &mut DefaultTerminal,
    app: &mut App,
    channels: &Channels,
    interval: Duration,
) -> anyhow::Result<()> {
    let Channels {
        results,
        commands,
        fetched,
        fetches,
    } = channels;
    // What the poller was last told to load; it starts on the overview by itself.
    let mut focus = Focus::Overview;
    loop {
        while let Ok(result) = results.try_recv() {
            app.apply(result);
        }
        // Derived here and not where views change: a refresh can move the selection to
        // another vertex, and the first snapshot of a job is what names its vertices.
        let wanted = app.focus();
        if wanted != focus {
            let _ = commands.send(PollerCommand::Focus(wanted.clone()));
            focus = wanted;
        }
        // Drained in every view: a result that lands after its node view closed is
        // dropped instead of waiting in the channel for the next node view.
        while let Ok(content) = fetched.try_recv() {
            if let View::Node(view) = &mut app.view {
                view.apply(content);
            }
        }
        if let View::Node(view) = &mut app.view {
            view.poll_follow(interval, fetches);
        }
        terminal.draw(|frame| ui::draw(frame, app))?;

        if !event::poll(Duration::from_millis(100))? {
            continue;
        }
        let Event::Key(key) = event::read()? else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        let typing = matches!(&app.view, View::Node(view) if view.search_input.is_some());
        if (key.code == KeyCode::Char('q') && !typing)
            || (key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL))
        {
            return Ok(());
        }
        if let View::Node(view) = &mut app.view {
            match view.handle_key(key, fetches) {
                KeyOutcome::Handled => {}
                KeyOutcome::Refresh => {
                    let _ = commands.send(PollerCommand::RefreshNow);
                }
                KeyOutcome::Back => app.view = View::Cluster,
            }
            continue;
        }
        match (&app.view, key.code) {
            (_, KeyCode::Char('r')) => {
                let _ = commands.send(PollerCommand::RefreshNow);
            }
            (View::Jobs, KeyCode::Esc) => return Ok(()),
            (View::Jobs, KeyCode::Tab) => app.view = View::Cluster,
            (
                View::Cluster,
                KeyCode::Tab
                | KeyCode::Esc
                | KeyCode::Backspace
                | KeyCode::Left
                | KeyCode::Char('h'),
            ) => app.view = View::Jobs,
            (View::Cluster, KeyCode::Down | KeyCode::Char('j')) => app.cluster_table.select_next(),
            (View::Cluster, KeyCode::Up | KeyCode::Char('k')) => {
                app.cluster_table.select_previous();
            }
            (View::Cluster, KeyCode::Enter | KeyCode::Right | KeyCode::Char('l')) => {
                if let Some(node) = app.selected_node() {
                    app.view = View::Node(Box::new(NodeView::open(node, fetches)));
                }
            }
            (View::Jobs, KeyCode::Down | KeyCode::Char('j')) => app.table.select_next(),
            (View::Jobs, KeyCode::Up | KeyCode::Char('k')) => app.table.select_previous(),
            (View::Jobs, KeyCode::Enter | KeyCode::Right | KeyCode::Char('l')) => {
                if let Some(jid) = app.selected_job().map(|job| job.jid.clone()) {
                    app.open(Watch {
                        jid,
                        section: JobSection::Vertices,
                    });
                }
            }
            (
                View::JobDetail(_),
                KeyCode::Esc | KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h'),
            ) => app.view = View::Jobs,
            (View::JobDetail(_), KeyCode::Down | KeyCode::Char('j')) => {
                app.detail_table.select_next();
                app.panel_scroll = 0;
            }
            (View::JobDetail(_), KeyCode::Up | KeyCode::Char('k')) => {
                app.detail_table.select_previous();
                app.panel_scroll = 0;
            }
            (View::JobDetail(_), KeyCode::PageDown) => {
                app.panel_scroll = app.panel_scroll.saturating_add(PANEL_SCROLL_STEP);
            }
            (View::JobDetail(_), KeyCode::PageUp) => {
                app.panel_scroll = app.panel_scroll.saturating_sub(PANEL_SCROLL_STEP);
            }
            (
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Char(bracket @ ('[' | ']')),
            ) => {
                app.vertex_tab = app.vertex_tab.step(bracket == ']');
                app.panel_scroll = 0;
            }
            (
                View::JobDetail(watch),
                KeyCode::Tab | KeyCode::Char('1') | KeyCode::Char('2') | KeyCode::Char('3'),
            ) => {
                let section = match (key.code, watch.section) {
                    (KeyCode::Char('1'), _) => JobSection::Vertices,
                    (KeyCode::Char('2'), _) => JobSection::Checkpoints,
                    (KeyCode::Char('3'), _) => JobSection::Exceptions,
                    (_, JobSection::Vertices) => JobSection::Checkpoints,
                    (_, JobSection::Checkpoints) => JobSection::Exceptions,
                    (_, JobSection::Exceptions) => JobSection::Vertices,
                };
                if section != watch.section {
                    let jid = watch.jid.clone();
                    app.open(Watch { jid, section });
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::follow_selection;

    #[test]
    fn follows_the_same_item_and_falls_back_to_the_same_row() {
        let same = |a: &&str, b: &&str| a == b;

        assert_eq!(
            follow_selection(Some(1), &["a", "b"], &["x", "a", "b"], same),
            Some(2)
        );
        assert_eq!(
            follow_selection(Some(2), &["a", "b", "c"], &["a", "b"], same),
            Some(1)
        );
        assert_eq!(follow_selection(None, &[], &["a"], same), Some(0));
        assert_eq!(follow_selection(Some(0), &["a"], &[], same), None);
    }
}
