mod actions;
mod api;
mod diagnosis;
mod history;
mod node;
mod scan;
mod tls;
mod ui;
mod viewer;

use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use ratatui::DefaultTerminal;
use ratatui::crossterm::event::{
    self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEvent, KeyEventKind,
    KeyModifiers,
};
use ratatui::crossterm::execute;
use ratatui::widgets::TableState;

use actions::desk::Desk;
use actions::{Actions, Target};
use api::{
    CheckpointEntry, Client, ExceptionEntry, FlameMode, Focus, Job, JobCache, JobSection, Node,
    PanelData, PanelTab, PanelWatch, Snapshot, Vertex, VertexTab, Watch, WatchedJob,
};
use diagnosis::{ClusterDiagnosis, Diagnosis};
use history::MetricHistory;
use node::{FetchRequest, Fetched, KeyOutcome, NodeView};
use scan::{JobScan, ScanTarget};

#[derive(Parser)]
#[command(version, about = "Terminal monitor for Apache Flink clusters")]
struct Args {
    /// JobManager REST endpoint
    #[arg(short, long, default_value = "http://localhost:8081")]
    url: String,

    /// Refresh interval in seconds
    #[arg(short, long, default_value_t = 2, value_parser = clap::value_parser!(u64).range(1..))]
    interval: u64,

    /// Language of the diagnosis; everything else stays in English
    #[arg(long, value_enum, default_value_t = Lang::En)]
    lang: Lang,

    /// Offer actions that change the cluster, each after a confirmation. Needs --url
    #[arg(long, requires = "url")]
    allow_actions: bool,

    #[command(flatten)]
    tls: tls::TlsArgs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Lang {
    En,
    Ko,
}

type PollResult = Result<Snapshot, String>;

const PANEL_SCROLL_STEP: u16 = 5;

enum PollerCommand {
    RefreshNow,
    Focus(Focus),
}

/// What the Checkpoints section shows under its summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointTab {
    History,
    Configuration,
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

/// A scan older than this no longer describes the job, as after a long time in another
/// view. It leaves room for a slow round: 100 jobs of 4 vertices at a 100 ms round trip
/// take 80 s of requests, and the scan runs a quarter of the time.
const SCAN_VALID_FOR: Duration = Duration::from_secs(10 * 60);

/// What is known about a job from the background scan, or from when it was open.
pub struct ScannedJob {
    /// `None` when the job could never be loaded.
    pub diagnosis: Option<Diagnosis>,
    /// The latest scan failed, so `diagnosis` is from an earlier one.
    pub is_failing: bool,
    state: String,
    at: Instant,
}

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
    /// First visible line of the open panel or text page; back to the top whenever a key
    /// moves to another row, tab or section.
    pub panel_scroll: u16,
    /// Tab of the panel under the vertex table; kept across jobs and sections.
    pub vertex_tab: VertexTab,
    /// Which metrics of a vertex to show; kept across vertices.
    pub metric_filter: String,
    /// The filter being typed after `/`, until Enter or Esc.
    pub metric_input: Option<String>,
    pub metric_history: MetricHistory,
    pub flame_mode: FlameMode,
    pub checkpoint_tab: CheckpointTab,
    /// The checkpoint just closed, to select again once the history has loaded.
    closed_checkpoint: Option<u64>,
    /// Of the job opened last; `None` until it has loaded, and once it finished or was
    /// canceled.
    pub diagnosis: Option<Diagnosis>,
    pub cluster_diagnosis: ClusterDiagnosis,
    /// By job id.
    pub scanned_jobs: BTreeMap<String, ScannedJob>,
    scan_valid_for: Duration,
    pub lang: Lang,
    /// `None` without `--allow-actions`: nothing can then change the cluster.
    pub desk: Option<Desk>,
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
    pub fn selected_job(&self) -> Option<&Job> {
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

    /// The open job, once it has loaded.
    pub fn target(&self) -> Option<Target> {
        let watched = watched_for(&self.view, self.snapshot.as_ref())?;
        let detail = &watched.loaded.as_ref().ok()?.detail;
        Some(Target {
            jid: detail.jid.clone(),
            name: detail.name.clone(),
            start_time: detail.start_time,
        })
    }

    fn open_actions(&mut self) {
        if let Some(target) = self.target()
            && let Some(desk) = &mut self.desk
        {
            desk.open(target);
        }
    }

    fn has_dialog(&self) -> bool {
        self.desk.as_ref().is_some_and(|desk| desk.dialog.is_some())
    }

    fn discard_dialog_keys(&mut self) {
        if let Some(dialog) = self.desk.as_mut().and_then(|desk| desk.dialog.as_mut()) {
            dialog.discard_burst();
        }
    }

    /// Whether the key was for the actions dialog, which hides everything else.
    fn take_dialog_key(&mut self, key: KeyEvent, now: Instant) -> bool {
        let asks_to_quit = key.code == KeyCode::Char('q')
            || (key.code == KeyCode::Esc && matches!(self.view, View::Jobs));
        let Some(desk) = &mut self.desk else {
            return false;
        };
        if !asks_to_quit || desk.dialog.is_some() {
            desk.is_quitting = false;
        }
        let is_open = desk.dialog.is_some();
        desk.handle_key(key, now);
        is_open
    }

    fn may_quit(&mut self) -> bool {
        !self.desk.as_mut().is_some_and(Desk::holds_quit)
    }

    fn open(&mut self, watch: Watch) {
        self.detail_table.select(Some(0));
        self.panel_scroll = 0;
        self.closed_checkpoint = None;
        // Continues from the Jobs view's scan. Other time away from the job was not
        // observed, so waits start over.
        if !matches!(&self.view, View::JobDetail(old) if old.jid == watch.jid) {
            self.diagnosis = self
                .snapshot
                .as_ref()
                .and_then(|s| s.jobs.iter().find(|job| job.jid == watch.jid))
                .and_then(|job| self.scan_of(job))
                .and_then(|scan| scan.diagnosis.clone());
        }
        self.view = View::JobDetail(watch);
    }

    /// `None` until the job has been scanned, and again once that says nothing about now.
    pub fn scan_of(&self, job: &Job) -> Option<&ScannedJob> {
        self.scanned_jobs.get(&job.jid).filter(|scan| {
            let has_findings = || {
                let diagnosis = scan.diagnosis.as_ref();
                diagnosis.is_some_and(|d| d.confirmed().next().is_some())
            };
            // A job in a restart loop changes state all the time and keeps its findings,
            // but an all-clear from before the change is void.
            let still_applies = scan.state == job.state || has_findings();
            // A failed job does not change any more and is scanned only once.
            let is_final = scan.state == "FAILED" && job.state == "FAILED";
            still_applies && (is_final || scan.at.elapsed() < self.scan_valid_for)
        })
    }

    /// Jobs for the background scan, or `None` while the Jobs view does not show them.
    fn scan_targets(&self) -> Option<Vec<ScanTarget>> {
        let (View::Jobs, Some(snapshot), None) = (&self.view, &self.snapshot, &self.last_error)
        else {
            return None;
        };
        let targets = snapshot
            .jobs
            .iter()
            .filter(|job| api::is_diagnosed_state(&job.state))
            .map(|job| ScanTarget {
                jid: job.jid.clone(),
                state: job.state.clone(),
            });
        Some(targets.collect())
    }

    fn apply_scan(&mut self, scan: JobScan) {
        let Some(snapshot) = &self.snapshot else {
            return;
        };
        let ScanTarget { jid, state } = scan.target;
        let previous = self.scanned_jobs.remove(&jid);
        let now = Instant::now();
        let scanned = match (scan.loaded, previous) {
            (Ok(job), previous) => ScannedJob {
                diagnosis: Diagnosis::next(
                    previous.and_then(|p| p.diagnosis),
                    &job,
                    &snapshot.cluster,
                    now,
                ),
                is_failing: false,
                state,
                at: now,
            },
            (Err(_), Some(mut previous)) => {
                if let Some(diagnosis) = &mut previous.diagnosis {
                    diagnosis.interrupt();
                }
                previous.is_failing = true;
                // Findings expire by when they were made. Without any, what counts is that
                // the job was just tried in this state.
                let diagnosis = previous.diagnosis.as_ref();
                if diagnosis.is_none_or(|d| d.confirmed().next().is_none()) {
                    previous.state = state;
                    previous.at = now;
                }
                previous
            }
            (Err(_), None) => ScannedJob {
                diagnosis: None,
                is_failing: true,
                state,
                at: now,
            },
        };
        self.scanned_jobs.insert(jid, scanned);
    }

    fn interrupt_scans(&mut self) {
        for diagnosis in self
            .scanned_jobs
            .values_mut()
            .filter_map(|scanned| scanned.diagnosis.as_mut())
        {
            diagnosis.interrupt();
        }
    }

    /// Whether the section is text to scroll, with no rows to select.
    fn is_text(&self, section: JobSection) -> bool {
        match section {
            JobSection::Diagnosis
            | JobSection::Configuration
            | JobSection::Accumulators
            | JobSection::Graph
            | JobSection::Skew => true,
            JobSection::Checkpoints => self.checkpoint_tab == CheckpointTab::Configuration,
            JobSection::Vertices | JobSection::CheckpointDetail(_) | JobSection::Exceptions => {
                false
            }
        }
    }

    /// What the poller should load for the current view and selection.
    fn focus(&self) -> Focus {
        match &self.view {
            View::Jobs | View::Node(_) => Focus::Overview,
            View::Cluster => Focus::Cluster,
            View::JobDetail(watch) => Focus::Job(watch.clone(), self.panel_watch()),
        }
    }

    fn open_selected_checkpoint(&mut self) {
        let watched = watched_for(&self.view, self.snapshot.as_ref());
        let selected = self.detail_table.selected();
        if let Some(watched) = watched
            && let Some(entry) = selected.and_then(|row| checkpoint_history(watched).get(row))
        {
            let watch = Watch {
                jid: watched.watch.jid.clone(),
                section: JobSection::CheckpointDetail(entry.id),
            };
            self.open(watch);
        }
    }

    fn close_checkpoint(&mut self, jid: String, id: u64) {
        self.open(Watch {
            jid,
            section: JobSection::Checkpoints,
        });
        self.closed_checkpoint = Some(id);
    }

    /// The selected vertex is known only once the job has loaded, so this stays `None`
    /// until a snapshot carries the open job's vertices.
    fn panel_watch(&self) -> Option<PanelWatch> {
        let watched = watched_for(&self.view, self.snapshot.as_ref())?;
        let tab = match watched.watch.section {
            JobSection::Vertices => match self.vertex_tab {
                VertexTab::Detail => return None,
                VertexTab::Metrics => PanelTab::Metrics(self.metric_filter.clone()),
                VertexTab::FlameGraph => PanelTab::FlameGraph(self.flame_mode),
                tab => PanelTab::Vertex(tab),
            },
            JobSection::CheckpointDetail(id) => PanelTab::Checkpoint(id),
            _ => return None,
        };
        let vertex_ids = match tab {
            PanelTab::Checkpoint(_) => operator_ids(Some(watched)),
            _ => vertex_ids(Some(watched)),
        };
        let vertex_id = vertex_ids.into_iter().nth(self.detail_table.selected()?)?;
        Some(PanelWatch { vertex_id, tab })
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
                match &snapshot.nodes {
                    Some(Ok(nodes)) => self.cluster_diagnosis.update(nodes, Instant::now()),
                    _ => self.cluster_diagnosis.interrupt(Instant::now()),
                }
                let detail_row = self.detail_selection_after(&snapshot);
                self.detail_table.select(detail_row);
                // Only the Cluster view loads nodes; keeping the last list lets the
                // selection follow the same node when that view opens again.
                if snapshot.nodes.is_none() {
                    snapshot.nodes = self.snapshot.as_mut().and_then(|s| s.nodes.take());
                }
                if snapshot.config.is_none() {
                    snapshot.config = self.snapshot.as_mut().and_then(|s| s.config.take());
                }
                if let Some(watched) = watched_for(&self.view, Some(&snapshot)) {
                    match &watched.loaded {
                        Ok(job) => {
                            self.diagnosis = Diagnosis::next(
                                self.diagnosis.take(),
                                job,
                                &snapshot.cluster,
                                Instant::now(),
                            );
                        }
                        Err(_) => self.interrupt_diagnosis(),
                    }
                }
                self.scanned_jobs
                    .retain(|jid, _| snapshot.jobs.iter().any(|job| job.jid == *jid));
                if !matches!(self.view, View::Jobs) {
                    self.interrupt_scans();
                }
                // So that the list agrees with the job when it is closed again.
                if let Some(diagnosis) = &self.diagnosis
                    && let Some(watched) = watched_for(&self.view, Some(&snapshot))
                    && let Ok(job) = &watched.loaded
                {
                    self.scanned_jobs.insert(
                        diagnosis.jid.clone(),
                        ScannedJob {
                            diagnosis: Some(diagnosis.clone()),
                            is_failing: false,
                            state: job.detail.state.clone(),
                            at: Instant::now(),
                        },
                    );
                }
                self.record_metrics(&snapshot);
                self.snapshot = Some(snapshot);
                self.last_error = None;
                self.last_update = Some(Instant::now());
            }
            // Keep the previous snapshot on screen: a transient REST failure should not
            // blank out the last known state while someone is diagnosing the cluster.
            Err(error) => {
                self.last_error = Some(error);
                self.interrupt_diagnosis();
                self.interrupt_scans();
                self.cluster_diagnosis.interrupt(Instant::now());
            }
        }
    }

    fn record_metrics(&mut self, snapshot: &Snapshot) {
        let is_shown = self.vertex_tab == VertexTab::Metrics
            && matches!(&self.view, View::JobDetail(w) if w.section == JobSection::Vertices);
        if !is_shown {
            self.metric_history.clear();
            return;
        }
        if let Some(watched) = watched_for(&self.view, Some(snapshot))
            && let Ok(job) = &watched.loaded
            && let Some(panel) = &job.panel
            && let Ok(PanelData::Metrics(metrics)) = &panel.data
        {
            let vertex_id = &panel.watch.vertex_id;
            self.metric_history
                .record(&watched.watch.jid, vertex_id, metrics);
        }
    }

    /// While a filter is typed, every key belongs to it.
    fn type_filter(
        &mut self,
        KeyEvent {
            code, modifiers, ..
        }: KeyEvent,
    ) {
        let Some(input) = &mut self.metric_input else {
            return;
        };
        match code {
            KeyCode::Esc => self.metric_input = None,
            KeyCode::Enter => {
                self.metric_filter = input.trim().to_owned();
                self.metric_input = None;
                self.panel_scroll = 0;
            }
            KeyCode::Backspace => {
                input.pop();
            }
            KeyCode::Char(ch) if !modifiers.contains(KeyModifiers::CONTROL) => input.push(ch),
            _ => {}
        }
    }

    fn interrupt_diagnosis(&mut self) {
        if let Some(diagnosis) = &mut self.diagnosis {
            diagnosis.interrupt();
        }
    }

    fn detail_selection_after(&mut self, snapshot: &Snapshot) -> Option<usize> {
        let selected = self.detail_table.selected();
        let Some(new) = watched_for(&self.view, Some(snapshot)) else {
            return selected;
        };
        if new.watch.section == JobSection::Checkpoints
            && let history = checkpoint_history(new)
            && !history.is_empty()
            && let Some(closed) = self.closed_checkpoint.take()
        {
            let row = history.iter().position(|entry| entry.id == closed);
            return Some(row.unwrap_or(0));
        }
        let old = watched_for(&self.view, self.snapshot.as_ref());
        let (old_rows, new_rows) = match new.watch.section {
            JobSection::Vertices => (vertex_ids(old), vertex_ids(Some(new))),
            JobSection::Checkpoints => (checkpoint_ids(old), checkpoint_ids(Some(new))),
            JobSection::CheckpointDetail(_) => (operator_ids(old), operator_ids(Some(new))),
            JobSection::Exceptions => (exception_ids(old), exception_ids(Some(new))),
            JobSection::Diagnosis
            | JobSection::Configuration
            | JobSection::Accumulators
            | JobSection::Graph
            | JobSection::Skew => return selected,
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

/// The Job section's pages in the order `]` walks them.
fn step_job_page(page: JobSection, forward: bool) -> JobSection {
    const PAGES: [JobSection; 4] = [
        JobSection::Configuration,
        JobSection::Accumulators,
        JobSection::Graph,
        JobSection::Skew,
    ];
    let index = PAGES.iter().position(|p| *p == page).unwrap_or(0);
    let step = if forward { 1 } else { PAGES.len() - 1 };
    PAGES[(index + step) % PAGES.len()]
}

/// The job's sections in the order Tab walks them. A page opened inside a section
/// counts as that section.
fn step_section(section: JobSection, forward: bool) -> JobSection {
    use JobSection::*;
    let (previous, next) = match section {
        Vertices => (Configuration, Checkpoints),
        Checkpoints | CheckpointDetail(_) => (Vertices, Exceptions),
        Exceptions => (Checkpoints, Diagnosis),
        Diagnosis => (Exceptions, Configuration),
        Configuration | Accumulators | Graph | Skew => (Diagnosis, Vertices),
    };
    if forward { next } else { previous }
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

fn checkpoint_history(watched: &WatchedJob) -> &[CheckpointEntry] {
    match watched.loaded.as_ref().map(|loaded| &loaded.checkpoints) {
        Ok(Some(Ok(checkpoints))) => &checkpoints.stats.history,
        _ => &[],
    }
}

fn checkpoint_ids(watched: Option<&WatchedJob>) -> Vec<String> {
    let history = watched.map_or(&[][..], checkpoint_history);
    history.iter().map(|entry| entry.id.to_string()).collect()
}

/// Vertex ids of the open checkpoint's operator rows.
fn operator_ids(watched: Option<&WatchedJob>) -> Vec<String> {
    let Some(Ok(loaded)) = watched.map(|w| &w.loaded) else {
        return Vec::new();
    };
    let Some(Ok(checkpoint)) = &loaded.checkpoint else {
        return Vec::new();
    };
    checkpoint
        .operators(&loaded.detail)
        .map(|(_, vertex, _)| vertex.id.clone())
        .collect()
}

/// A failure has no id of its own; its time and task tell it apart from the others.
fn exception_ids(watched: Option<&WatchedJob>) -> Vec<String> {
    let entries: &[ExceptionEntry] = match watched.map(|w| &w.loaded) {
        Some(Ok(loaded)) => match &loaded.exceptions {
            Some(Ok(exceptions)) => &exceptions.history.entries,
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
    let tls = args.tls.config()?;
    let new_client = |timeout| Client::new(&args.url, timeout, tls.clone());
    let client = new_client(interval.max(Duration::from_secs(5)));
    let (results, commands) = spawn_poller(client, interval);
    let scan_client = new_client(interval.max(Duration::from_secs(5)));
    let (scans, scan_targets) = scan::spawn_scanner(scan_client, interval);
    let (fetched, fetches) = node::spawn_fetcher(new_client(NODE_FETCH_TIMEOUT));
    let desk = args.allow_actions.then(|| {
        let timeout = interval.max(Duration::from_secs(10));
        Desk::new(Actions::new(&args.url, timeout, tls.clone()))
    });

    let mut app = App {
        url: if args.tls.insecure {
            format!(
                "(certificate not checked) {}",
                api::without_credentials(&args.url)
            )
        } else {
            api::without_credentials(&args.url)
        },
        view: View::Jobs,
        snapshot: None,
        last_error: None,
        last_update: None,
        table: TableState::default(),
        cluster_table: TableState::default(),
        detail_table: TableState::default(),
        panel_scroll: 0,
        vertex_tab: VertexTab::Detail,
        metric_filter: String::new(),
        metric_input: None,
        metric_history: MetricHistory::default(),
        flame_mode: FlameMode::Mixed,
        checkpoint_tab: CheckpointTab::History,
        closed_checkpoint: None,
        diagnosis: None,
        cluster_diagnosis: ClusterDiagnosis::default(),
        scanned_jobs: BTreeMap::new(),
        scan_valid_for: SCAN_VALID_FOR.max(interval * 2),
        lang: args.lang,
        desk,
    };

    let mut terminal = ratatui::init();
    let channels = Channels {
        results,
        commands,
        fetched,
        fetches,
        scans,
        scan_targets,
    };
    let outcome = run(&mut terminal, &mut app, &channels, interval);
    ratatui::restore();
    if let Some(desk) = &app.desk {
        print!("{}", desk.farewell());
    }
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
        let mut cache = JobCache::default();
        loop {
            let result = client
                .snapshot(&focus, &mut cache)
                .map_err(|e| format!("{e:#}"));
            if result_tx.send(result).is_err() {
                return;
            }
            let first = match command_rx.recv_timeout(interval) {
                Ok(command) => command,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return,
            };
            for command in std::iter::once(first).chain(command_rx.try_iter()) {
                match command {
                    PollerCommand::Focus(next) => focus = next,
                    PollerCommand::RefreshNow => cache.clear(),
                }
            }
        }
    });
    (result_rx, command_tx)
}

/// Has the terminal mark pasted text while the actions dialog is open, which must not take
/// it for typing. Ends with the event loop, also when that panics.
struct PasteMarks(bool);

impl PasteMarks {
    /// A terminal that cannot do it is no reason to stop: pasted keys arrive together,
    /// which the dialog does not accept either.
    fn set(&mut self, on: bool) {
        if on != self.0 {
            self.0 = on;
            let _ = if on {
                execute!(std::io::stdout(), EnableBracketedPaste)
            } else {
                execute!(std::io::stdout(), DisableBracketedPaste)
            };
        }
    }
}

impl Drop for PasteMarks {
    fn drop(&mut self) {
        self.set(false);
    }
}

fn is_interrupt_key(key: KeyEvent) -> bool {
    key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL)
}

/// Drops what is waiting. Returns whether keys were among it, and whether Ctrl-C was.
fn drain_keys() -> std::io::Result<(bool, bool)> {
    let (mut has_keys, mut has_interrupt) = (false, false);
    while event::poll(Duration::ZERO)? {
        if let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            has_keys = true;
            has_interrupt |= is_interrupt_key(key);
        }
    }
    Ok((has_keys, has_interrupt))
}

struct Channels {
    results: Receiver<PollResult>,
    commands: Sender<PollerCommand>,
    fetched: Receiver<Fetched>,
    fetches: Sender<FetchRequest>,
    scans: Receiver<JobScan>,
    scan_targets: Sender<Vec<ScanTarget>>,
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
        scans,
        scan_targets,
    } = channels;
    // What the poller was last told to load; it starts on the overview by itself.
    let mut focus = Focus::Overview;
    let mut paste_marks = PasteMarks(false);
    loop {
        if let Some(desk) = &mut app.desk {
            desk.poll();
            paste_marks.set(desk.dialog.is_some());
        }
        while let Ok(result) = results.try_recv() {
            app.apply(result);
            if let Some(targets) = app.scan_targets() {
                let _ = scan_targets.send(targets);
            }
        }
        while let Ok(scan) = scans.try_recv() {
            app.apply_scan(scan);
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
            view.poll(interval, fetches);
        }
        terminal.draw(|frame| ui::draw(frame, app))?;
        if let Some(desk) = &mut app.desk {
            desk.drawn(Instant::now());
        }

        if !event::poll(Duration::from_millis(100))? {
            continue;
        }
        let Event::Key(key) = event::read()? else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        let is_interrupt = is_interrupt_key(key);
        if !is_interrupt && app.has_dialog() {
            let (is_burst, has_interrupt) = drain_keys()?;
            if has_interrupt {
                return Ok(());
            }
            if is_burst {
                app.discard_dialog_keys();
                continue;
            }
        }
        if !is_interrupt && app.take_dialog_key(key, Instant::now()) {
            continue;
        }
        let typing = app.metric_input.is_some()
            || matches!(&app.view, View::Node(view) if view.search_input.is_some());
        if is_interrupt {
            return Ok(());
        }
        if key.code == KeyCode::Char('q') && !typing {
            if app.may_quit() {
                return Ok(());
            }
            continue;
        }
        if app.metric_input.is_some() {
            app.type_filter(key);
            continue;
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
            (View::Jobs, KeyCode::Esc) => {
                if app.may_quit() {
                    return Ok(());
                }
            }
            (View::JobDetail(_), KeyCode::Char('x')) => {
                app.open_actions();
                // Typed before the menu was there.
                if drain_keys()?.1 {
                    return Ok(());
                }
            }
            (View::Jobs, KeyCode::Tab) => {
                app.panel_scroll = 0;
                app.view = View::Cluster;
            }
            (
                View::Cluster,
                KeyCode::Tab
                | KeyCode::Esc
                | KeyCode::Backspace
                | KeyCode::Left
                | KeyCode::Char('h'),
            ) => app.view = View::Jobs,
            (View::Cluster, KeyCode::Down | KeyCode::Char('j')) => {
                app.cluster_table.select_next();
                app.panel_scroll = 0;
            }
            (View::Cluster, KeyCode::Up | KeyCode::Char('k')) => {
                app.cluster_table.select_previous();
                app.panel_scroll = 0;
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
                View::JobDetail(Watch {
                    jid,
                    section: JobSection::CheckpointDetail(id),
                }),
                KeyCode::Esc | KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h'),
            ) => {
                let (jid, id) = (jid.clone(), *id);
                app.close_checkpoint(jid, id);
            }
            (
                View::JobDetail(_),
                KeyCode::Esc | KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h'),
            ) => app.view = View::Jobs,
            (
                View::JobDetail(Watch {
                    section: JobSection::Checkpoints,
                    ..
                }),
                KeyCode::Enter | KeyCode::Right | KeyCode::Char('l'),
            ) if app.checkpoint_tab == CheckpointTab::History => app.open_selected_checkpoint(),
            (
                View::JobDetail(Watch {
                    section: JobSection::Checkpoints,
                    ..
                }),
                KeyCode::Char('[' | ']'),
            ) => {
                app.checkpoint_tab = match app.checkpoint_tab {
                    CheckpointTab::History => CheckpointTab::Configuration,
                    CheckpointTab::Configuration => CheckpointTab::History,
                };
                app.panel_scroll = 0;
            }
            (
                View::JobDetail(Watch {
                    jid,
                    section:
                        section @ (JobSection::Configuration
                        | JobSection::Accumulators
                        | JobSection::Graph
                        | JobSection::Skew),
                }),
                KeyCode::Char(bracket @ ('[' | ']')),
            ) => {
                let section = step_job_page(*section, bracket == ']');
                let jid = jid.clone();
                app.open(Watch { jid, section });
            }
            (View::JobDetail(watch), KeyCode::Down | KeyCode::Char('j'))
                if app.is_text(watch.section) =>
            {
                app.panel_scroll = app.panel_scroll.saturating_add(1);
            }
            (View::JobDetail(watch), KeyCode::Up | KeyCode::Char('k'))
                if app.is_text(watch.section) =>
            {
                app.panel_scroll = app.panel_scroll.saturating_sub(1);
            }
            (View::JobDetail(_), KeyCode::Down | KeyCode::Char('j')) => {
                app.detail_table.select_next();
                app.panel_scroll = 0;
            }
            (View::JobDetail(_), KeyCode::Up | KeyCode::Char('k')) => {
                app.detail_table.select_previous();
                app.panel_scroll = 0;
            }
            (View::JobDetail(_) | View::Cluster, KeyCode::PageDown) => {
                app.panel_scroll = app.panel_scroll.saturating_add(PANEL_SCROLL_STEP);
            }
            (View::JobDetail(_) | View::Cluster, KeyCode::PageUp) => {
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
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Char('/'),
            ) if app.vertex_tab == VertexTab::Metrics => {
                app.metric_input = Some(app.metric_filter.clone());
            }
            (
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Char('m'),
            ) if app.vertex_tab == VertexTab::FlameGraph => {
                app.flame_mode = app.flame_mode.next();
                app.panel_scroll = 0;
            }
            (
                View::JobDetail(watch),
                KeyCode::Tab | KeyCode::BackTab | KeyCode::Char('1'..='5'),
            ) => {
                let section = match (key.code, watch.section) {
                    (KeyCode::Char('1'), _) => JobSection::Vertices,
                    (KeyCode::Char('2'), _) => JobSection::Checkpoints,
                    (KeyCode::Char('3'), _) => JobSection::Exceptions,
                    (KeyCode::Char('4'), _) => JobSection::Diagnosis,
                    (
                        KeyCode::Char('5'),
                        JobSection::Accumulators | JobSection::Graph | JobSection::Skew,
                    ) => watch.section,
                    (KeyCode::Char('5'), _) => JobSection::Configuration,
                    (code, section) => step_section(section, code == KeyCode::Tab),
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
    use super::*;
    use crate::api::{ClusterNodes, ClusterOverview, TaskManager};
    use crate::diagnosis::NodeProblem;

    fn app() -> App {
        App {
            url: String::new(),
            view: View::Cluster,
            snapshot: None,
            last_error: None,
            last_update: None,
            table: TableState::default(),
            cluster_table: TableState::default(),
            detail_table: TableState::default(),
            panel_scroll: 0,
            vertex_tab: VertexTab::Detail,
            metric_filter: String::new(),
            metric_input: None,
            metric_history: MetricHistory::default(),
            flame_mode: FlameMode::Mixed,
            checkpoint_tab: CheckpointTab::History,
            closed_checkpoint: None,
            diagnosis: None,
            cluster_diagnosis: ClusterDiagnosis::default(),
            scanned_jobs: BTreeMap::new(),
            scan_valid_for: SCAN_VALID_FOR,
            lang: Lang::En,
            desk: None,
        }
    }

    fn app_on_a_job(state: &str) -> App {
        let watch = Watch {
            jid: "3f9a1c".into(),
            section: JobSection::Vertices,
        };
        let mut app = app();
        app.view = View::JobDetail(watch.clone());
        app.snapshot = Some(snapshot(None, Some((watch, state))));
        let tls = Default::default();
        let actions = Actions::new("http://127.0.0.1:1", Duration::from_secs(1), tls);
        app.desk = Some(Desk::new(actions));
        app
    }

    #[test]
    fn the_dialog_opens_only_on_a_job_and_with_the_flag() {
        let is_open = |app: &mut App| {
            app.open_actions();
            app.desk.as_ref().is_some_and(|desk| desk.dialog.is_some())
        };
        assert!(is_open(&mut app_on_a_job("RUNNING")));

        let mut without_flag = app_on_a_job("RUNNING");
        without_flag.desk = None;
        assert!(!is_open(&mut without_flag));
        let mut elsewhere = app_on_a_job("RUNNING");
        elsewhere.view = View::Jobs;
        assert!(!is_open(&mut elsewhere));
    }

    #[test]
    fn the_open_dialog_takes_every_key() {
        let mut app = app_on_a_job("RUNNING");
        let now = Instant::now();
        assert!(!app.take_dialog_key(KeyCode::Char('q').into(), now));
        app.open_actions();
        assert!(app.take_dialog_key(KeyCode::Char('q').into(), now));
        assert!(app.take_dialog_key(KeyCode::Esc.into(), now));
        assert!(!app.take_dialog_key(KeyCode::Char('q').into(), now));
    }

    #[test]
    fn actions_need_the_flag_and_an_address_given_with_it() {
        let parse = |args: &[&str]| Args::try_parse_from([&["flinktop"], args].concat());
        assert!(!parse(&["--url", "http://a"]).unwrap().allow_actions);
        assert!(parse(&["--allow-actions"]).is_err());
        assert!(
            parse(&["--url", "http://a", "--allow-actions"])
                .unwrap()
                .allow_actions
        );
    }

    fn snapshot(taskmanagers: Option<&[&str]>, watched: Option<(Watch, &str)>) -> Snapshot {
        Snapshot {
            cluster: ClusterOverview::default(),
            jobs: Vec::new(),
            watched: watched.map(|(watch, state)| WatchedJob {
                loaded: Ok(api::LoadedJob {
                    detail: api::JobDetail {
                        jid: watch.jid.clone(),
                        state: state.into(),
                        ..Default::default()
                    },
                    panel: None,
                    checkpoints: None,
                    checkpoint: None,
                    page: None,
                    exceptions: None,
                }),
                watch,
            }),
            nodes: taskmanagers.map(|ids| {
                Ok(ClusterNodes {
                    jobmanager: None,
                    taskmanagers: ids
                        .iter()
                        .map(|id| TaskManager {
                            id: (*id).into(),
                            ..Default::default()
                        })
                        .collect(),
                })
            }),
            config: None,
        }
    }

    #[test]
    fn notices_a_taskmanager_lost_while_another_view_was_open() {
        let mut app = app();
        app.apply(Ok(snapshot(Some(&["a", "b"]), None)));
        app.apply(Ok(snapshot(None, None)));
        app.apply(Err("timed out".into()));
        assert_eq!(app.cluster_diagnosis.confirmed().count(), 0);

        app.apply(Ok(snapshot(Some(&["a"]), None)));
        let lost: Vec<_> = app.cluster_diagnosis.confirmed().collect();
        assert!(
            matches!(&lost[..], [f] if matches!(&f.problem, NodeProblem::TaskManagerLost { id, .. } if id == "b")),
            "{lost:?}"
        );
    }

    fn listed(jobs: &[(&str, &str)]) -> Snapshot {
        let mut listed = snapshot(None, None);
        listed.jobs = jobs
            .iter()
            .map(|(jid, state)| Job {
                jid: (*jid).into(),
                state: (*state).into(),
                ..Default::default()
            })
            .collect();
        listed
    }

    fn watch(jid: &str) -> Watch {
        Watch {
            jid: jid.into(),
            section: JobSection::Vertices,
        }
    }

    fn scan(jid: &str, state: &str, exception: Option<&str>) -> JobScan {
        let watched = snapshot(None, Some((watch(jid), state))).watched.unwrap();
        let mut loaded = watched.loaded;
        if let (Ok(job), Some(stacktrace)) = (&mut loaded, exception) {
            let entry = ExceptionEntry {
                stacktrace: stacktrace.into(),
                ..Default::default()
            };
            let mut exceptions = api::Exceptions::default();
            exceptions.history.entries.push(entry);
            job.exceptions = Some(Ok(exceptions.into()));
        }
        let target = ScanTarget {
            jid: jid.into(),
            state: state.into(),
        };
        JobScan { target, loaded }
    }

    fn findings(app: &App, row: usize) -> Option<usize> {
        let scan = app.scan_of(&app.snapshot.as_ref()?.jobs[row])?;
        Some(scan.diagnosis.as_ref()?.confirmed().count())
    }

    fn app_with_jobs(jobs: &[(&str, &str)]) -> App {
        let mut app = app();
        app.view = View::Jobs;
        app.apply(Ok(listed(jobs)));
        app
    }

    #[test]
    fn scans_the_jobs_worth_diagnosing_while_the_list_is_open() {
        let mut app = app_with_jobs(&[("a", "RUNNING"), ("b", "FAILED"), ("c", "FINISHED")]);
        let targets = app.scan_targets().unwrap().into_iter().map(|t| t.jid);
        assert_eq!(targets.collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(findings(&app, 0), None);

        app.apply_scan(scan("a", "RUNNING", None));
        assert_eq!(findings(&app, 0), Some(0));

        app.open(watch("a"));
        assert!(app.diagnosis.is_some(), "continues from the scan");
        assert!(app.scan_targets().is_none());

        app.apply(Ok(listed(&[])));
        assert!(app.scanned_jobs.is_empty(), "the jobs are gone");
    }

    #[test]
    fn a_state_change_voids_an_all_clear_but_not_a_finding() {
        let mut app = app_with_jobs(&[("a", "RUNNING"), ("b", "RUNNING")]);
        app.apply_scan(scan("a", "RUNNING", None));
        app.apply_scan(scan("b", "RUNNING", Some("x.Bad: record")));

        app.apply(Ok(listed(&[("a", "FAILED"), ("b", "RESTARTING")])));

        assert_eq!(findings(&app, 0), None);
        assert_eq!(findings(&app, 1), Some(1));
    }

    #[test]
    fn a_failed_scan_keeps_what_was_found_before() {
        let mut app = app_with_jobs(&[("a", "RUNNING"), ("b", "RUNNING")]);
        app.apply_scan(scan("a", "RUNNING", Some("x.Bad: record")));
        for jid in ["a", "b"] {
            app.apply_scan(JobScan {
                loaded: Err("timed out".into()),
                ..scan(jid, "RUNNING", None)
            });
        }

        assert_eq!(findings(&app, 0), Some(1));
        assert!(app.scanned_jobs.values().all(|scan| scan.is_failing));
        assert!(app.scanned_jobs["b"].diagnosis.is_none());
    }

    #[test]
    fn a_job_that_cannot_be_loaded_is_not_shown_as_unchecked() {
        let mut app = app_with_jobs(&[("a", "RUNNING")]);
        app.apply_scan(scan("a", "RUNNING", None));
        app.apply(Ok(listed(&[("a", "RESTARTING")])));
        app.apply_scan(JobScan {
            loaded: Err("500".into()),
            ..scan("a", "RESTARTING", None)
        });

        let job = &app.snapshot.as_ref().unwrap().jobs[0];
        assert!(app.scan_of(job).unwrap().is_failing);
    }

    fn checkpoints(ids: &[u64]) -> Snapshot {
        let mut opened = snapshot(
            None,
            Some((
                Watch {
                    jid: "a".into(),
                    section: JobSection::Checkpoints,
                },
                "RUNNING",
            )),
        );
        let mut loaded = api::Checkpoints::default();
        loaded.stats.history = ids
            .iter()
            .map(|id| CheckpointEntry {
                id: *id,
                ..Default::default()
            })
            .collect();
        let job = opened.watched.as_mut().unwrap().loaded.as_mut().unwrap();
        job.checkpoints = Some(Ok(loaded.into()));
        opened
    }

    #[test]
    fn closing_a_checkpoint_selects_it_again_although_the_rows_moved() {
        let mut app = app();
        app.open(Watch {
            jid: "a".into(),
            section: JobSection::Checkpoints,
        });
        app.apply(Ok(checkpoints(&[9, 8, 7])));
        app.detail_table.select(Some(1));
        app.open_selected_checkpoint();
        assert!(matches!(
            &app.view,
            View::JobDetail(watch) if watch.section == JobSection::CheckpointDetail(8)
        ));

        app.close_checkpoint("a".into(), 8);
        app.apply(Ok(checkpoints(&[11, 10, 9, 8])));
        assert_eq!(app.detail_table.selected(), Some(3));

        app.close_checkpoint("a".into(), 8);
        app.apply(Ok(checkpoints(&[30, 29])));
        assert_eq!(app.detail_table.selected(), Some(0), "Flink dropped it");
    }

    #[test]
    fn the_selected_operator_row_decides_whose_subtasks_are_loaded() {
        let mut app = app();
        let section = JobSection::CheckpointDetail(8);
        app.open(Watch {
            jid: "a".into(),
            section,
        });
        let View::JobDetail(watch) = &app.view else {
            unreachable!("just opened");
        };
        let mut opened = snapshot(None, Some((watch.clone(), "RUNNING")));
        let job = opened.watched.as_mut().unwrap().loaded.as_mut().unwrap();
        job.detail.vertices = ["src", "finished", "sink"]
            .map(|id| Vertex {
                id: id.into(),
                ..Default::default()
            })
            .into();
        let mut checkpoint = CheckpointEntry::default();
        for id in ["sink", "src"] {
            checkpoint.tasks.insert(id.into(), Default::default());
        }
        job.checkpoint = Some(Ok(checkpoint.into()));
        app.apply(Ok(opened));
        app.detail_table.select(Some(1));

        assert_eq!(
            app.panel_watch(),
            Some(PanelWatch {
                vertex_id: "sink".into(),
                tab: PanelTab::Checkpoint(8),
            })
        );
    }

    #[test]
    fn job_pages_go_round_in_both_directions() {
        use JobSection::{Accumulators, Configuration, Graph, Skew};
        for (page, next) in [
            (Configuration, Accumulators),
            (Accumulators, Graph),
            (Graph, Skew),
            (Skew, Configuration),
        ] {
            assert_eq!(step_job_page(page, true), next);
            assert_eq!(step_job_page(next, false), page);
        }
    }

    #[test]
    fn job_sections_go_round_in_both_directions() {
        use JobSection::{
            CheckpointDetail, Checkpoints, Configuration, Diagnosis, Exceptions, Skew, Vertices,
        };
        for (section, next) in [
            (Vertices, Checkpoints),
            (Checkpoints, Exceptions),
            (Exceptions, Diagnosis),
            (Diagnosis, Configuration),
            (Configuration, Vertices),
        ] {
            assert_eq!(step_section(section, true), next);
            assert_eq!(step_section(next, false), section);
        }
        assert_eq!(step_section(CheckpointDetail(7), true), Exceptions);
        assert_eq!(step_section(CheckpointDetail(7), false), Vertices);
        assert_eq!(step_section(Skew, true), Vertices);
        assert_eq!(step_section(Skew, false), Diagnosis);
    }

    #[test]
    fn metric_history_starts_over_after_another_tab_was_open() {
        let mut app = app();
        app.open(watch("a"));
        app.vertex_tab = VertexTab::Metrics;
        let sample = || {
            let mut opened = snapshot(None, Some((watch("a"), "RUNNING")));
            let job = opened.watched.as_mut().unwrap().loaded.as_mut().unwrap();
            let metric = api::VertexMetric {
                name: "busy".into(),
                max: Some(1.0),
                sum: None,
            };
            job.panel = Some(api::LoadedPanel {
                watch: PanelWatch {
                    vertex_id: "v".into(),
                    tab: PanelTab::Metrics(String::new()),
                },
                data: Ok(PanelData::Metrics(api::VertexMetrics {
                    metrics: vec![metric],
                    ..Default::default()
                })),
            });
            opened
        };
        app.apply(Ok(sample()));
        app.apply(Ok(sample()));
        assert_eq!(app.metric_history.of("busy").len(), 2);

        app.vertex_tab = VertexTab::SubTasks;
        app.apply(Ok(snapshot(None, Some((watch("a"), "RUNNING")))));
        app.vertex_tab = VertexTab::Metrics;
        app.apply(Ok(sample()));
        assert_eq!(app.metric_history.of("busy").len(), 1);
    }

    #[test]
    fn a_metric_filter_applies_on_enter_only() {
        let mut app = app();
        let mut press = |code: KeyCode| {
            app.type_filter(code.into());
            (app.metric_filter.clone(), app.metric_input.clone())
        };
        assert_eq!(press(KeyCode::Char('x')), (String::new(), None));

        app.metric_input = Some("in".into());
        app.type_filter(KeyCode::Char('q').into());
        app.type_filter(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL));
        app.type_filter(KeyCode::Backspace.into());
        assert_eq!(app.metric_input.as_deref(), Some("in"));
        app.type_filter(KeyCode::Enter.into());
        assert_eq!((app.metric_filter.as_str(), app.metric_input), ("in", None));
    }

    #[test]
    fn a_scan_expires_unless_the_job_failed_for_good() {
        let mut app = app_with_jobs(&[("a", "RUNNING"), ("b", "FAILED")]);
        for (jid, state) in [("a", "RUNNING"), ("b", "FAILED")] {
            app.apply_scan(scan(jid, state, Some("x.Bad: record")));
        }
        app.scan_valid_for = Duration::ZERO;

        assert_eq!(findings(&app, 0), None);
        assert_eq!(findings(&app, 1), Some(1));
    }

    #[test]
    fn an_unreadable_exception_list_does_not_erase_a_failure() {
        let jobs = [("a", "FAILED")];
        let mut app = app_with_jobs(&jobs);
        app.apply_scan(scan("a", "FAILED", Some("x.Bad: record")));
        app.open(watch("a"));

        let mut loaded = scan("a", "FAILED", None).loaded;
        loaded.as_mut().unwrap().exceptions = Some(Err("timed out".into()));
        let mut opened = listed(&jobs);
        opened.watched = Some(WatchedJob {
            watch: watch("a"),
            loaded,
        });
        app.apply(Ok(opened));
        app.view = View::Jobs;

        assert_eq!(findings(&app, 0), Some(1));
    }

    #[test]
    fn the_list_agrees_with_a_job_that_was_open() {
        let jobs = [("a", "RUNNING")];
        let mut app = app_with_jobs(&jobs);
        app.apply_scan(scan("a", "RUNNING", None));
        app.open(watch("a"));

        let mut opened = listed(&jobs);
        opened.watched = Some(WatchedJob {
            watch: watch("a"),
            loaded: scan("a", "RUNNING", Some("x.Bad: record")).loaded,
        });
        app.apply(Ok(opened));
        app.view = View::Jobs;

        assert_eq!(findings(&app, 0), Some(1));
    }

    #[test]
    fn keeps_the_diagnosis_across_sections_but_not_across_jobs() {
        let watch = |jid: &str, section| Watch {
            jid: jid.into(),
            section,
        };
        let mut app = app();
        let vertices = watch("a", JobSection::Vertices);
        app.open(vertices.clone());
        app.apply(Ok(snapshot(None, Some((vertices.clone(), "RUNNING")))));
        assert!(app.diagnosis.is_some());

        app.open(watch("a", JobSection::Diagnosis));
        app.apply(Ok(snapshot(None, Some((vertices.clone(), "RUNNING")))));
        assert!(app.diagnosis.is_some());

        app.open(watch("b", JobSection::Vertices));
        app.apply(Ok(snapshot(None, Some((vertices, "RUNNING")))));
        assert!(app.diagnosis.is_none(), "a late snapshot of the old job");
    }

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
