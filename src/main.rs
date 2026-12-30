mod actions;
mod analysis;
mod api;
mod diagnosis;
mod history;
mod investigation;
mod node;
mod scan;
mod tls;
mod ui;
mod viewer;

use std::collections::{BTreeMap, VecDeque};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::Parser;
use ratatui::DefaultTerminal;
use ratatui::crossterm::event::{
    self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEvent, KeyEventKind,
    KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::crossterm::execute;
use ratatui::widgets::TableState;
use ui::hits::Hit;
use ui::{Direction, GraphView, Scroll};

use actions::desk::Desk;
use actions::{Actions, Target};
use analysis::{Analysis, Item, Origin};
use api::{
    CheckpointEntry, Client, ClusterNodes, ExceptionEntry, FlameMode, Focus, Job, JobCache,
    JobSection, MetricChoice, Node, PanelData, PanelTab, PanelWatch, Snapshot, Vertex, VertexTab,
    Watch, WatchedJob,
};
use diagnosis::{ClusterDiagnosis, Diagnosis};
use history::MetricHistory;
use investigation::{Investigation, Plan};
use node::{FetchRequest, Fetched, KeyOutcome, NodeView};
use scan::{JobScan, NodeScan, ScanTarget};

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
    /// The problems of all jobs and nodes.
    Analysis,
    JobDetail(Watch),
    Node(Box<NodeView>),
}

impl View {
    /// The views over the whole cluster in the order Tab walks them, or `None` inside a job
    /// or node.
    fn step(&self, forward: bool) -> Option<Self> {
        let (previous, next) = match self {
            Self::Jobs => (Self::Analysis, Self::Cluster),
            Self::Cluster => (Self::Jobs, Self::Analysis),
            Self::Analysis => (Self::Cluster, Self::Jobs),
            Self::JobDetail(_) | Self::Node(_) => return None,
        };
        Some(if forward { next } else { previous })
    }
}

/// How many nodes were read, or why they could not be.
pub type NodeCheck = Result<usize, String>;

/// Long enough to be recognized, too short to be waited for.
const START_SHOWN_AT_LEAST: Duration = Duration::from_millis(500);
const START_SHOWN_AT_MOST: Duration = scan::FIRST_ROUND;

/// Fetches of logs and thread dumps can take seconds on a large file; this bounds them
/// apart from the poller's timeout, which follows the refresh interval.
const NODE_FETCH_TIMEOUT: Duration = Duration::from_secs(60);

/// The same problem can have come back with another cause.
const FOUND_IS_KEPT: Duration = Duration::from_secs(60);

/// A scan older than this no longer describes the job, as after a long time in another
/// view. It leaves room for a slow round: 100 jobs of 4 vertices at a 100 ms round trip
/// take 10 s with 8 requests at a time, and the scan runs a quarter of the time.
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

/// How long the typing of a metric filter has to pause before Flink is asked for what it
/// matches.
const TYPING_PAUSE: Duration = Duration::from_millis(250);

/// The values of the Metrics tab are loaded from a row that moves in steps of this many, so
/// that scrolling by a row does not ask Flink again each time.
const METRIC_ROWS_STEP: usize = 10;

/// A metric filter while it is typed.
pub struct TypedFilter {
    pub text: String,
    /// What Esc goes back to.
    before: MetricChoice,
    /// When the text last changed, until the metrics that it matches are asked for.
    changed_at: Option<Instant>,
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
    pub panel_scroll: Scroll,
    /// Tab of the panel under the vertex table; kept across jobs and sections.
    pub vertex_tab: VertexTab,
    /// Which metrics of a vertex to show; kept across vertices.
    pub metric_choice: MetricChoice,
    /// The filter being typed after `/`, until Enter or Esc.
    pub metric_input: Option<TypedFilter>,
    pub metric_history: MetricHistory,
    pub flame_mode: FlameMode,
    pub checkpoint_tab: CheckpointTab,
    pub graph: GraphView,
    /// Switched with `M`: the mouse is left to the terminal, to select and scroll with.
    leaves_mouse: bool,
    /// The checkpoint just closed, to select again once the history has loaded.
    closed_checkpoint: Option<u64>,
    /// Of the job opened last; `None` until it has loaded, and once it finished or was
    /// canceled.
    pub diagnosis: Option<Diagnosis>,
    pub cluster_diagnosis: ClusterDiagnosis,
    pub node_check: Option<NodeCheck>,
    nodes_read_at: Option<Instant>,
    pub analysis: Analysis,
    pub analysis_table: TableState,
    /// The last one asked for, also after it is over.
    pub investigation: Option<Investigation>,
    /// Whether the Analysis view shows it instead of the list.
    pub shows_investigation: bool,
    /// Whether the open job or node was opened from the Analysis view, to go back there.
    is_from_analysis: bool,
    /// Since when the start screen shows; `None` once it is over.
    pub started: Option<Instant>,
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
        self.panel_scroll.top = 0;
        self.closed_checkpoint = None;
        // Continues from the background scan. Other time away from the job was not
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

    /// Jobs for the background scan, or `None` while nothing shows what it finds.
    fn scan_targets(&self) -> Option<Vec<ScanTarget>> {
        let (Some(_), Some(snapshot), None) =
            (self.view.step(true), &self.snapshot, &self.last_error)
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

    /// Whether the background scan should read the nodes: the Cluster view has the poller do
    /// it, and more often.
    fn wants_node_scan(&self) -> bool {
        self.last_error.is_none() && !matches!(self.view, View::Cluster)
    }

    fn apply_node_scan(&mut self, scan: NodeScan) {
        // The poller has read them since; an older list would lack a TaskManager that is new.
        if self.nodes_read_at.is_some_and(|at| scan.started < at) {
            return;
        }
        self.judge_nodes(&scan.loaded);
        if let Ok(nodes) = scan.loaded {
            self.follow_node(&nodes);
            if let Some(snapshot) = &mut self.snapshot {
                snapshot.nodes = Some(Ok(nodes));
            }
        }
    }

    fn judge_nodes(&mut self, nodes: &Result<ClusterNodes, String>) {
        let now = Instant::now();
        self.nodes_read_at = Some(now);
        self.node_check = Some(match nodes {
            Ok(nodes) => {
                self.cluster_diagnosis.update(nodes, now);
                Ok(1 + nodes.taskmanagers.len())
            }
            Err(error) => {
                self.cluster_diagnosis.interrupt(now);
                Err(error.clone())
            }
        });
    }

    /// Keeps the same node selected in the Cluster view.
    fn follow_node(&mut self, new: &ClusterNodes) {
        let old = self.snapshot.as_ref().map_or(Vec::new(), cluster_ids);
        let new = cluster_row_ids(new);
        let selected = self.cluster_table.selected();
        let row = follow_selection(selected, &old, &new, |a, b| a == b);
        self.cluster_table.select(row);
    }

    fn update_analysis(&mut self, now: Instant) {
        let jobs = self.snapshot.iter().flat_map(|snapshot| &snapshot.jobs);
        let jobs = jobs.map(|job| (job, self.scan_of(job)));
        let nodes = self.node_check.as_ref();
        let mut new = Analysis::new(jobs, nodes, &self.cluster_diagnosis, now);
        new.is_outdated = self.last_error.is_some();
        let selected = self.analysis_table.selected();
        let row = follow_selection(selected, &self.analysis.items, &new.items, Item::is_same);
        self.analysis_table.select(row);
        self.analysis = new;
    }

    fn selected_problem(&self) -> Option<&Item> {
        match &self.investigation {
            // As it is now, or as it was if it has passed.
            Some(investigation) if self.shows_investigation => {
                let mut items = self.analysis.items.iter();
                let current = items.find(|item| item.is_same(&investigation.item));
                current.or(Some(&investigation.item))
            }
            _ => self.analysis.items.get(self.analysis_table.selected()?),
        }
    }

    /// Where to look for the cause of the selected problem, if there is more to find.
    pub fn investigation_plan(&self) -> Option<Plan> {
        let item = self.selected_problem()?;
        // The age of a problem that has passed grows no more, so its time is kept instead.
        if let Some(investigation) = &self.investigation
            && self.shows_investigation
            && !self.analysis.items.iter().any(|other| other.is_same(item))
        {
            return Some(investigation.plan.clone());
        }
        let ended = match &item.origin {
            Origin::Job { jid, .. } => {
                let jobs = self.snapshot.iter().flat_map(|snapshot| &snapshot.jobs);
                let mut job = jobs.filter(|job| job.jid == *jid);
                job.next().map(|job| job.start_time + job.duration.max(0))
            }
            Origin::Node(_) => None,
        };
        Plan::new(item, ended)
    }

    /// Shows what was found just before; asked again from there, it looks again.
    fn investigate(&mut self, client: &Client) {
        let Some(plan) = self.investigation_plan() else {
            return;
        };
        let Some(item) = self.selected_problem().cloned() else {
            return;
        };
        let known = self.investigation.as_ref();
        let is_known = known.is_some_and(|i| {
            i.item.is_same(&item) && (i.is_running() || i.updated.elapsed() < FOUND_IS_KEPT)
        });
        let is_running = known.is_some_and(Investigation::is_running);
        if !is_known || (self.shows_investigation && !is_running) {
            self.investigation = Some(Investigation::start(item, plan, client.clone()));
        }
        self.shows_investigation = true;
        self.panel_scroll.top = 0;
    }

    /// Stops it, or goes back to the list. Returns whether there was one to leave.
    fn leave_investigation(&mut self) -> bool {
        if !std::mem::take(&mut self.shows_investigation) {
            return false;
        }
        self.panel_scroll.top = 0;
        if let Some(investigation) = self.investigation.as_mut().filter(|i| i.is_running()) {
            investigation.stop();
            self.shows_investigation = true;
        }
        true
    }

    fn open_selected_problem(&mut self) {
        let Some(item) = self.selected_problem().cloned() else {
            return;
        };
        match &item.origin {
            Origin::Job { jid, .. } => {
                let watch = Watch {
                    jid: jid.clone(),
                    section: JobSection::Diagnosis,
                };
                self.open(watch);
            }
            Origin::Node(finding) => {
                let id = match &finding.node {
                    Node::JobManager => None,
                    Node::TaskManager(id) => Some(id.clone()),
                };
                let ids = self.snapshot.as_ref().map_or(Vec::new(), cluster_ids);
                let row = ids.iter().position(|other| *other == id);
                self.cluster_table.select(Some(row.unwrap_or(0)));
                self.panel_scroll.top = 0;
                self.view = View::Cluster;
            }
        }
        self.is_from_analysis = true;
    }

    fn go_back(&mut self) {
        self.panel_scroll.top = 0;
        self.view = if std::mem::take(&mut self.is_from_analysis) {
            View::Analysis
        } else {
            View::Jobs
        };
    }

    /// Any key ends the start screen, and most then do what they do elsewhere. Returns whether
    /// this one only ends it: `Esc` would quit and `Enter` open a job, which someone who was
    /// told to press any key does not expect.
    fn ends_start_only(&mut self, key: KeyCode) -> bool {
        self.started.take().is_some()
            && self.snapshot.is_some()
            && matches!(key, KeyCode::Esc | KeyCode::Enter)
    }

    /// How many of the first checks are done, and of how many.
    pub fn start_progress(&self) -> (usize, usize) {
        let is_connected = usize::from(self.snapshot.is_some());
        let has_nodes = usize::from(self.node_check.is_some());
        let Analysis {
            jobs, jobs_checked, ..
        } = self.analysis;
        (is_connected + has_nodes + jobs_checked, 2 + jobs)
    }

    /// The start screen stays while there is nothing else to show.
    fn end_start(&mut self, now: Instant) {
        let (Some(since), Some(_)) = (self.started, &self.snapshot) else {
            return;
        };
        let (done, total) = self.start_progress();
        let shown_for = now.duration_since(since);
        if shown_for >= START_SHOWN_AT_MOST || (done == total && shown_for >= START_SHOWN_AT_LEAST)
        {
            self.started = None;
        }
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
            | JobSection::Skew => true,
            JobSection::Graph => !self.graph.has_cards(),
            JobSection::Checkpoints => self.checkpoint_tab == CheckpointTab::Configuration,
            JobSection::Vertices | JobSection::CheckpointDetail(_) | JobSection::Exceptions => {
                false
            }
        }
    }

    /// What the poller should load for the current view and selection.
    fn focus(&self) -> Focus {
        match &self.view {
            View::Jobs | View::Analysis | View::Node(_) => Focus::Overview,
            View::Cluster => Focus::Cluster,
            View::JobDetail(watch) => Focus::Job(watch.clone(), self.panel_watch()),
        }
    }

    /// What a click or a turn of the wheel does: it changes here what is selected or
    /// shown, and returns the keys that do the rest.
    fn take_mouse(&mut self, mouse: MouseEvent) -> Vec<KeyCode> {
        let is_typing = self.metric_input.is_some()
            || matches!(&self.view, View::Node(view) if view.search_input.is_some());
        // The actions take keys only: a slip of the hand must not answer a question that
        // changes a cluster.
        if self.has_dialog() || is_typing || self.started.is_some() || self.leaves_mouse {
            return Vec::new();
        }
        // As any key does: the warning before quitting is for the next key only.
        if let Some(desk) = &mut self.desk {
            desk.is_quitting = false;
        }
        let (step, lines) = match mouse.kind {
            MouseEventKind::ScrollDown => (KeyCode::Down, WHEEL_LINES),
            MouseEventKind::ScrollUp => (KeyCode::Up, -WHEEL_LINES),
            MouseEventKind::Down(MouseButton::Left) => return self.click(mouse.column, mouse.row),
            _ => return Vec::new(),
        };
        if ui::hits::is_over_rows(mouse.column, mouse.row) {
            return vec![step];
        }
        match &self.view {
            View::Jobs => Vec::new(),
            // Its texts scroll by key. Its list of files has rows only.
            View::Node(view) if matches!(view.body, node::NodeBody::Text { .. }) => {
                vec![step; usize::from(WHEEL_LINES.unsigned_abs())]
            }
            View::Node(_) => Vec::new(),
            View::Cluster | View::Analysis | View::JobDetail(_) => {
                self.panel_scroll.by(lines);
                Vec::new()
            }
        }
    }

    fn click(&mut self, column: u16, row: u16) -> Vec<KeyCode> {
        match ui::hits::at(column, row) {
            Some(Hit::Key(code)) => return vec![code],
            Some(Hit::View(index)) => {
                let view = match index {
                    0 => View::Jobs,
                    1 => View::Cluster,
                    _ => View::Analysis,
                };
                self.panel_scroll.top = 0;
                self.is_from_analysis = false;
                self.view = view;
            }
            Some(Hit::VertexTab(tab)) => {
                self.vertex_tab = tab;
                self.panel_scroll.top = 0;
            }
            Some(Hit::Metrics(choice)) => {
                self.choose_metrics(match choice {
                    0 => MetricChoice::Usual,
                    1 => MetricChoice::Custom,
                    _ => MetricChoice::Named(String::new()),
                });
            }
            Some(Hit::CheckpointTab(tab)) => {
                self.checkpoint_tab = tab;
                self.panel_scroll.top = 0;
            }
            Some(Hit::Page(section)) => {
                if let View::JobDetail(watch) = &self.view
                    && watch.section != section
                {
                    let jid = watch.jid.clone();
                    self.open(Watch { jid, section });
                }
            }
            Some(Hit::Row(index)) => {
                let table = match &mut self.view {
                    View::Jobs => &mut self.table,
                    View::Cluster => &mut self.cluster_table,
                    View::Analysis => &mut self.analysis_table,
                    View::JobDetail(_) => &mut self.detail_table,
                    View::Node(view) => &mut view.files,
                };
                if table.selected() == Some(index) {
                    return vec![KeyCode::Enter];
                }
                table.select(Some(index));
                self.panel_scroll.top = 0;
            }
            Some(Hit::Rows) | None => {}
        }
        Vec::new()
    }

    /// A job opens on its graph: the whole of it first, then its parts.
    fn open_selected_job(&mut self) {
        if let Some(jid) = self.selected_job().map(|job| job.jid.clone()) {
            let section = JobSection::Graph;
            self.open(Watch { jid, section });
            self.is_from_analysis = false;
        }
    }

    /// Opens the Graph page, or from there the Vertices section, on the vertex that was
    /// selected in the other.
    fn open_with_vertex(&mut self, section: JobSection) {
        let View::JobDetail(watch) = &self.view else {
            return;
        };
        let shows_vertices = matches!(watch.section, JobSection::Vertices | JobSection::Graph);
        let selected = self.detail_table.selected().filter(|_| shows_vertices);
        let jid = watch.jid.clone();
        self.open(Watch { jid, section });
        if selected.is_some() {
            self.detail_table.select(selected);
        }
    }

    /// Whether the key was for the Graph page: `m` for its other form, and on the cards
    /// the keys that move between them and open one.
    fn take_graph_key(&mut self, code: KeyCode) -> bool {
        let Some(watched) = watched_for(&self.view, self.snapshot.as_ref()) else {
            return false;
        };
        // A job that failed to load shows no graph, so its keys keep their usual meaning.
        let (JobSection::Graph, Ok(job)) = (watched.watch.section, &watched.loaded) else {
            return false;
        };
        let direction = match code {
            KeyCode::Char('m') => {
                self.graph.is_list = !self.graph.is_list;
                self.panel_scroll.top = 0;
                return true;
            }
            _ if !self.graph.has_cards() => return false,
            KeyCode::Char('f') => {
                self.graph.is_still = !self.graph.is_still;
                return true;
            }
            KeyCode::Enter => {
                self.open_with_vertex(JobSection::Vertices);
                return true;
            }
            KeyCode::Up | KeyCode::Char('k') => Direction::Up,
            KeyCode::Down | KeyCode::Char('j') => Direction::Down,
            KeyCode::Left | KeyCode::Char('h') => Direction::Left,
            KeyCode::Right | KeyCode::Char('l') => Direction::Right,
            _ => return false,
        };
        if let Some(selected) = self.detail_table.selected()
            && let Some(next) = ui::graph_step(&job.detail, selected, direction)
        {
            self.detail_table.select(Some(next));
            self.panel_scroll.top = 0;
        }
        true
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
                VertexTab::Metrics => PanelTab::Metrics(self.metric_choice.clone()),
                VertexTab::FlameGraph => PanelTab::FlameGraph(self.flame_mode),
                tab => PanelTab::Vertex(tab),
            },
            JobSection::CheckpointDetail(id) => PanelTab::Checkpoint(id),
            _ => return None,
        };
        let first_row = match tab {
            PanelTab::Metrics(_) => {
                let top = usize::from(self.panel_scroll.top);
                top - top % METRIC_ROWS_STEP
            }
            _ => 0,
        };
        let vertex_ids = match tab {
            PanelTab::Checkpoint(_) => operator_ids(Some(watched)),
            _ => vertex_ids(Some(watched)),
        };
        let vertex_id = vertex_ids.into_iter().nth(self.detail_table.selected()?)?;
        Some(PanelWatch {
            vertex_id,
            tab,
            first_row,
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
                if let Some(Ok(nodes)) = &snapshot.nodes {
                    self.follow_node(nodes);
                }
                if let Some(nodes) = &snapshot.nodes {
                    self.judge_nodes(nodes);
                }
                let detail_row = self.detail_selection_after(&snapshot);
                self.detail_table.select(detail_row);
                // The poller loads nodes only for the Cluster view; keeping the last list lets the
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
                if self.view.step(true).is_none() {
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
                .record(&watched.watch.jid, vertex_id, metrics, Instant::now());
        }
    }

    /// Without a filter yet, `/` shows all metrics at once, so that typing narrows what is on
    /// screen.
    fn start_filter(&mut self) {
        let before = self.metric_choice.clone();
        let text = match &before {
            MetricChoice::Named(text) => text.clone(),
            _ => String::new(),
        };
        self.choose_metrics(MetricChoice::Named(text.clone()));
        self.metric_input = Some(TypedFilter {
            text,
            before,
            changed_at: None,
        });
    }

    fn choose_metrics(&mut self, choice: MetricChoice) {
        if self.metric_choice != choice {
            self.metric_choice = choice;
            self.panel_scroll.top = 0;
        }
    }

    /// While a filter is typed, every key belongs to it.
    fn type_filter(
        &mut self,
        KeyEvent {
            code, modifiers, ..
        }: KeyEvent,
        now: Instant,
    ) {
        let Some(input) = &mut self.metric_input else {
            return;
        };
        match code {
            KeyCode::Esc => {
                let before = input.before.clone();
                self.metric_input = None;
                self.choose_metrics(before);
            }
            KeyCode::Enter => {
                let text = input.text.trim().to_owned();
                self.metric_input = None;
                self.choose_metrics(MetricChoice::Named(text));
            }
            KeyCode::Backspace => {
                input.text.pop();
                input.changed_at = Some(now);
            }
            KeyCode::Char(ch) if !modifiers.contains(KeyModifiers::CONTROL) => {
                input.text.push(ch);
                input.changed_at = Some(now);
            }
            _ => {}
        }
    }

    /// Shows what the typed filter matches once the typing pauses: every key would otherwise
    /// ask Flink again.
    fn apply_typed_filter(&mut self, now: Instant) {
        let Some(input) = &mut self.metric_input else {
            return;
        };
        if input
            .changed_at
            .is_some_and(|at| now.duration_since(at) >= TYPING_PAUSE)
        {
            input.changed_at = None;
            let text = input.text.trim().to_owned();
            self.choose_metrics(MetricChoice::Named(text));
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
            JobSection::Vertices | JobSection::Graph => (vertex_ids(old), vertex_ids(Some(new))),
            JobSection::Checkpoints => (checkpoint_ids(old), checkpoint_ids(Some(new))),
            JobSection::CheckpointDetail(_) => (operator_ids(old), operator_ids(Some(new))),
            JobSection::Exceptions => (exception_ids(old), exception_ids(Some(new))),
            JobSection::Diagnosis
            | JobSection::Configuration
            | JobSection::Accumulators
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
    let (node_scans, node_requests) =
        scan::spawn_node_scanner(new_client(interval.max(Duration::from_secs(5))));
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
        panel_scroll: Scroll::default(),
        vertex_tab: VertexTab::Detail,
        metric_choice: MetricChoice::default(),
        metric_input: None,
        metric_history: MetricHistory::default(),
        flame_mode: FlameMode::Mixed,
        checkpoint_tab: CheckpointTab::History,
        graph: GraphView::default(),
        leaves_mouse: false,
        closed_checkpoint: None,
        diagnosis: None,
        cluster_diagnosis: ClusterDiagnosis::default(),
        node_check: None,
        nodes_read_at: None,
        analysis: Analysis::default(),
        analysis_table: TableState::default(),
        is_from_analysis: false,
        investigation: None,
        shows_investigation: false,
        started: Some(Instant::now()),
        scanned_jobs: BTreeMap::new(),
        scan_valid_for: SCAN_VALID_FOR.max(interval * 2),
        lang: args.lang,
        desk,
    };

    let mut terminal = ratatui::try_init()
        .inspect_err(|_| {
            // It can fail after it has changed the terminal.
            let _ = ratatui::try_restore();
        })
        .context("flinktop needs a terminal")?;
    let channels = Channels {
        results,
        commands,
        fetched,
        fetches,
        scans,
        scan_targets,
        node_scans,
        node_requests,
        client: new_client(NODE_FETCH_TIMEOUT),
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

/// Has the terminal report clicks and the wheel. Ends with the event loop, also when that
/// panics, or the shell would get them as text.
struct MouseCapture(bool);

impl MouseCapture {
    /// A terminal that cannot do it is no reason to stop: the keys do everything.
    fn set(&mut self, on: bool) {
        if on != self.0 {
            self.0 = on;
            let _ = report_mouse(on);
        }
    }
}

/// Clicks and the wheel only. crossterm's own capture also asks for every move of the
/// pointer, each of which would come over the connection and draw the screen again.
#[cfg(not(windows))]
fn report_mouse(on: bool) -> std::io::Result<()> {
    use ratatui::crossterm::style::Print;
    // Mode 1000 reports buttons and the wheel, 1006 writes them so that columns past 223
    // work.
    let modes = if on {
        "\x1b[?1000h\x1b[?1006h"
    } else {
        "\x1b[?1006l\x1b[?1000l"
    };
    execute!(std::io::stdout(), Print(modes))
}

/// The console of Windows has no such modes; crossterm asks it in its own way.
#[cfg(windows)]
fn report_mouse(on: bool) -> std::io::Result<()> {
    use ratatui::crossterm::event::{DisableMouseCapture, EnableMouseCapture};
    if on {
        execute!(std::io::stdout(), EnableMouseCapture)
    } else {
        execute!(std::io::stdout(), DisableMouseCapture)
    }
}

impl Drop for MouseCapture {
    fn drop(&mut self) {
        self.set(false);
    }
}

/// The lines a text moves by a notch of the wheel.
const WHEEL_LINES: i16 = 3;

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
    node_scans: Receiver<NodeScan>,
    node_requests: Sender<()>,
    /// For investigations, each of which has a thread of its own.
    client: Client,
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
        node_scans,
        node_requests,
        client,
    } = channels;
    // What the poller was last told to load; it starts on the overview by itself.
    let mut focus = Focus::Overview;
    let mut paste_marks = PasteMarks(false);
    let mut mouse_capture = MouseCapture(false);
    // Keys that a click or the wheel stands for.
    let mut clicked: VecDeque<KeyCode> = VecDeque::new();
    loop {
        mouse_capture.set(!app.leaves_mouse);
        if let Some(desk) = &mut app.desk {
            desk.poll();
            paste_marks.set(desk.dialog.is_some());
        }
        while let Ok(result) = results.try_recv() {
            app.apply(result);
            if let Some(targets) = app.scan_targets() {
                let _ = scan_targets.send(targets);
            }
            if app.wants_node_scan() {
                let _ = node_requests.send(());
            }
        }
        while let Ok(scan) = scans.try_recv() {
            app.apply_scan(scan);
        }
        while let Ok(scan) = node_scans.try_recv() {
            app.apply_node_scan(scan);
        }
        if let Some(investigation) = &mut app.investigation {
            investigation.poll();
        }
        app.update_analysis(Instant::now());
        app.end_start(Instant::now());
        app.apply_typed_filter(Instant::now());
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
        // The keys of one turn of the wheel are one step to the eye.
        if clicked.is_empty() {
            terminal.draw(|frame| ui::draw(frame, app))?;
            // Derived here and not where views change: a refresh can move the selection to
            // another vertex, and the first snapshot of a job is what names its vertices.
            // After the drawing, which is what keeps the scroll position of the Metrics tab
            // within its rows.
            let wanted = app.focus();
            if wanted != focus {
                let _ = commands.send(PollerCommand::Focus(wanted.clone()));
                focus = wanted;
            }
            if let Some(desk) = &mut app.desk {
                desk.drawn(Instant::now());
            }
        }

        let key = match clicked.pop_front() {
            Some(code) => KeyEvent::from(code),
            None if !event::poll(Duration::from_millis(100))? => continue,
            None => match event::read()? {
                Event::Key(key) => key,
                Event::Mouse(mouse) => {
                    clicked.extend(app.take_mouse(mouse));
                    continue;
                }
                _ => continue,
            },
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        let is_interrupt = is_interrupt_key(key);
        if app.ends_start_only(key.code) {
            continue;
        }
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
            app.type_filter(key, Instant::now());
            continue;
        }
        if key.code == KeyCode::Char('M') && !typing {
            app.leaves_mouse = !app.leaves_mouse;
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
        if app.take_graph_key(key.code) {
            continue;
        }
        match (&app.view, key.code) {
            (View::JobDetail(_), KeyCode::Char('g')) => app.open_with_vertex(JobSection::Graph),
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
            (view, KeyCode::Tab | KeyCode::BackTab) if view.step(true).is_some() => {
                if let Some(view) = view.step(key.code == KeyCode::Tab) {
                    app.panel_scroll.top = 0;
                    app.is_from_analysis = false;
                    app.view = view;
                }
            }
            (
                View::Cluster | View::Analysis,
                KeyCode::Esc | KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h'),
            ) => {
                if !(matches!(app.view, View::Analysis) && app.leave_investigation()) {
                    app.go_back();
                }
            }
            (View::Cluster, KeyCode::Down | KeyCode::Char('j')) => {
                app.cluster_table.select_next();
                app.panel_scroll.top = 0;
            }
            (View::Cluster, KeyCode::Up | KeyCode::Char('k')) => {
                app.cluster_table.select_previous();
                app.panel_scroll.top = 0;
            }
            (View::Cluster, KeyCode::Enter | KeyCode::Right | KeyCode::Char('l')) => {
                if let Some(node) = app.selected_node() {
                    app.view = View::Node(Box::new(NodeView::open(node, fetches)));
                }
            }
            (View::Analysis, KeyCode::Char('a')) => app.investigate(client),
            (View::Analysis, KeyCode::Down | KeyCode::Char('j')) if app.shows_investigation => {
                app.panel_scroll.by(1);
            }
            (View::Analysis, KeyCode::Up | KeyCode::Char('k')) if app.shows_investigation => {
                app.panel_scroll.by(-1);
            }
            (View::Analysis, KeyCode::Down | KeyCode::Char('j')) => {
                app.analysis_table.select_next();
                app.panel_scroll.top = 0;
            }
            (View::Analysis, KeyCode::Up | KeyCode::Char('k')) => {
                app.analysis_table.select_previous();
                app.panel_scroll.top = 0;
            }
            (View::Analysis, KeyCode::Enter | KeyCode::Right | KeyCode::Char('l')) => {
                app.open_selected_problem();
            }
            (View::Jobs, KeyCode::Down | KeyCode::Char('j')) => app.table.select_next(),
            (View::Jobs, KeyCode::Up | KeyCode::Char('k')) => app.table.select_previous(),
            (View::Jobs, KeyCode::Enter | KeyCode::Right | KeyCode::Char('l')) => {
                app.open_selected_job();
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
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Esc,
            ) if app.vertex_tab == VertexTab::Metrics
                && app.metric_choice != MetricChoice::Usual
                && app.panel_watch().is_some() =>
            {
                app.choose_metrics(MetricChoice::Usual);
            }
            (
                View::JobDetail(_),
                KeyCode::Esc | KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h'),
            ) => app.go_back(),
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
                app.panel_scroll.top = 0;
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
                app.panel_scroll.by(1);
            }
            (View::JobDetail(watch), KeyCode::Up | KeyCode::Char('k'))
                if app.is_text(watch.section) =>
            {
                app.panel_scroll.by(-1);
            }
            (View::JobDetail(_), KeyCode::Down | KeyCode::Char('j')) => {
                app.detail_table.select_next();
                app.panel_scroll.top = 0;
            }
            (View::JobDetail(_), KeyCode::Up | KeyCode::Char('k')) => {
                app.detail_table.select_previous();
                app.panel_scroll.top = 0;
            }
            (View::JobDetail(_) | View::Cluster | View::Analysis, KeyCode::PageDown) => {
                app.panel_scroll.page(1);
            }
            (View::JobDetail(_) | View::Cluster | View::Analysis, KeyCode::PageUp) => {
                app.panel_scroll.page(-1);
            }
            (
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Char(bracket @ ('[' | ']')),
            ) => {
                app.vertex_tab = app.vertex_tab.step(bracket == ']');
                app.panel_scroll.top = 0;
            }
            (
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Char('/'),
            ) if app.vertex_tab == VertexTab::Metrics => app.start_filter(),
            (
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Char('m'),
            ) if app.vertex_tab == VertexTab::Metrics => {
                app.choose_metrics(app.metric_choice.next());
            }
            (
                View::JobDetail(Watch {
                    section: JobSection::Vertices,
                    ..
                }),
                KeyCode::Char('m'),
            ) if app.vertex_tab == VertexTab::FlameGraph => {
                app.flame_mode = app.flame_mode.next();
                app.panel_scroll.top = 0;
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
    use crate::api::{ClusterOverview, TaskManager};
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
            panel_scroll: Scroll::default(),
            vertex_tab: VertexTab::Detail,
            metric_choice: MetricChoice::default(),
            metric_input: None,
            metric_history: MetricHistory::default(),
            flame_mode: FlameMode::Mixed,
            checkpoint_tab: CheckpointTab::History,
            graph: GraphView::default(),
            leaves_mouse: false,
            closed_checkpoint: None,
            diagnosis: None,
            cluster_diagnosis: ClusterDiagnosis::default(),
            node_check: None,
            nodes_read_at: None,
            analysis: Analysis::default(),
            analysis_table: TableState::default(),
            is_from_analysis: false,
            investigation: None,
            shows_investigation: false,
            started: None,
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

    fn node_scan(ids: &[&str], started: Instant) -> NodeScan {
        NodeScan {
            started,
            loaded: snapshot(Some(ids), None).nodes.unwrap(),
        }
    }

    #[test]
    fn a_node_scan_older_than_the_last_look_loses_no_taskmanager() {
        let mut app = app_with_jobs(&[]);
        let before = Instant::now();
        app.apply_node_scan(node_scan(&["a", "b"], before));
        app.apply_node_scan(node_scan(&["a"], before));
        assert_eq!(app.cluster_diagnosis.confirmed().count(), 0);

        app.apply_node_scan(node_scan(&["a"], Instant::now()));
        app.update_analysis(Instant::now());
        assert_eq!(app.analysis.problems().count(), 1);
        assert_eq!(app.node_check, Some(Ok(2)));
    }

    #[test]
    fn leaving_the_cluster_view_does_not_start_the_waits_over() {
        let mut app = app();
        app.apply(Ok(snapshot(Some(&[]), None)));
        assert!(app.cluster_diagnosis.heartbeats_judged);
        assert!(!app.wants_node_scan(), "the poller reads them");
        app.view = View::Jobs;
        app.apply(Ok(snapshot(None, None)));
        assert!(app.cluster_diagnosis.heartbeats_judged);
        assert!(app.wants_node_scan());

        app.apply(Err("timed out".into()));
        assert!(!app.wants_node_scan());
    }

    #[test]
    fn the_analysis_lists_the_worst_first_and_keeps_the_selection() {
        let jobs = [("a", "RUNNING"), ("b", "FAILED"), ("c", "FINISHED")];
        let mut app = app_with_jobs(&jobs);
        app.apply_scan(scan("a", "RUNNING", Some("x.Bad: record")));
        app.update_analysis(Instant::now());
        assert_eq!((app.analysis.jobs, app.analysis.jobs_checked), (2, 1));
        assert_eq!(app.analysis_table.selected(), Some(0));

        app.apply_scan(scan("b", "FAILED", None));
        app.update_analysis(Instant::now());
        let severities: Vec<_> = app.analysis.items.iter().map(|i| i.severity).collect();
        assert_eq!(severities[0], diagnosis::Severity::Critical);
        assert_eq!(
            app.analysis.items.len(),
            2,
            "a failure without a cause counts"
        );
        assert!(!app.analysis.is_complete(), "the nodes are not read yet");
        let row = app.analysis_table.selected().unwrap();
        assert!(matches!(&app.analysis.items[row].origin, Origin::Job { jid, .. } if jid == "a"));
    }

    #[test]
    fn a_job_that_is_down_for_a_known_reason_is_not_unclear() {
        for (state, exception, is_unclear) in [
            ("RESTARTING", Some("x.Bad: record"), false),
            ("RESTARTING", None, true),
            ("RUNNING", Some("x.Bad: record"), true),
        ] {
            let mut app = app_with_jobs(&[("a", state)]);
            let mut scan = scan("a", state, exception);
            let vertex = Vertex {
                status: "RUNNING".into(),
                ..Default::default()
            };
            scan.loaded.as_mut().unwrap().detail.vertices = vec![vertex];
            app.apply_scan(scan);
            app.update_analysis(Instant::now());
            assert_eq!(!app.analysis.unclear.is_empty(), is_unclear, "{state}");
        }
    }

    #[test]
    fn a_problem_opens_where_it_is_explained_and_a_job_leads_back() {
        let mut app = app_with_jobs(&[("a", "FAILED")]);
        app.view = View::Analysis;
        app.apply_node_scan(node_scan(&["t", "u"], Instant::now()));
        app.apply_node_scan(node_scan(&["u"], Instant::now()));
        app.apply_scan(scan("a", "FAILED", None));
        app.update_analysis(Instant::now());
        let is_job = |item: &Item| matches!(item.origin, Origin::Job { .. });

        let row = app.analysis.items.iter().position(is_job);
        app.analysis_table.select(row);
        app.open_selected_problem();
        assert!(
            matches!(&app.view, View::JobDetail(w) if w.section == JobSection::Diagnosis && w.jid == "a")
        );
        app.go_back();
        assert!(matches!(app.view, View::Analysis));

        let row = app.analysis.items.iter().position(|item| !is_job(item));
        app.cluster_table.select(Some(1));
        app.analysis_table.select(row);
        app.open_selected_problem();
        assert!(matches!(app.view, View::Cluster));
        assert_eq!(app.cluster_table.selected(), Some(0), "the JobManager");
        app.go_back();
        assert!(matches!(app.view, View::Analysis));
        app.go_back();
        assert!(matches!(app.view, View::Jobs));
    }

    #[test]
    fn the_start_screen_waits_for_the_first_checks_but_not_for_long() {
        let start = Instant::now();
        let later = |ms| start + Duration::from_millis(ms);
        let shows = |app: &mut App, ms| {
            app.update_analysis(later(ms));
            app.end_start(later(ms));
            app.started.is_some()
        };
        let mut unreachable = app();
        unreachable.started = Some(start);
        assert!(
            shows(&mut unreachable, 60_000),
            "there is nothing else to show"
        );

        let mut slow = app_with_jobs(&[("a", "RUNNING")]);
        slow.started = Some(start);
        assert!(shows(&mut slow, 2_900));
        assert_eq!(slow.start_progress(), (1, 3));
        assert!(!shows(&mut slow, 3_000));

        let mut fast = app_with_jobs(&[("a", "RUNNING")]);
        fast.started = Some(start);
        fast.apply_node_scan(node_scan(&["t"], Instant::now()));
        fast.apply_scan(scan("a", "RUNNING", None));
        assert!(shows(&mut fast, 100), "not only a flash");
        assert_eq!(fast.start_progress(), (3, 3));
        assert!(!shows(&mut fast, 500));
    }

    #[test]
    fn a_key_meant_for_the_start_screen_does_nothing_else() {
        for (key, is_connected, ends_only) in [
            (KeyCode::Enter, true, true),
            (KeyCode::Esc, true, true),
            (KeyCode::Tab, true, false),
            (KeyCode::Esc, false, false),
        ] {
            let mut app = if is_connected {
                app_with_jobs(&[])
            } else {
                app()
            };
            app.started = Some(Instant::now());
            assert_eq!(app.ends_start_only(key), ends_only, "{key:?}");
            assert!(!app.ends_start_only(key), "only once");
        }
    }

    #[test]
    fn a_failure_whose_exceptions_were_not_read_is_unclear() {
        let mut app = app_with_jobs(&[("a", "FAILED")]);
        let mut scan = scan("a", "FAILED", None);
        scan.loaded.as_mut().unwrap().exceptions = Some(Err("timed out".into()));
        app.apply_scan(scan);
        app.update_analysis(Instant::now());
        assert!(
            app.analysis.items.is_empty(),
            "not known to have no exception"
        );
        assert_eq!(app.analysis.unclear.len(), 1);
    }

    #[test]
    fn an_investigation_is_stopped_first_and_left_second_and_kept() {
        // Nothing listens there, so it ends by itself at the latest.
        let client = Client::new(
            "http://127.0.0.1:9",
            Duration::from_secs(1),
            Default::default(),
        );
        let mut app = app_with_jobs(&[("a", "FAILED"), ("b", "FAILED")]);
        app.view = View::Analysis;
        app.apply_scan(scan("a", "FAILED", None));
        app.apply_scan(scan("b", "FAILED", None));
        app.update_analysis(Instant::now());
        app.investigate(&client);
        let jid = |app: &App| match &app.investigation.as_ref().unwrap().item.origin {
            Origin::Job { jid, .. } => jid.clone(),
            Origin::Node(_) => panic!("no node has a problem"),
        };
        let first = jid(&app);
        assert!(app.shows_investigation);
        assert!(app.leave_investigation());
        assert!(app.shows_investigation, "only stopped");
        assert!(app.leave_investigation());
        assert!(!app.shows_investigation);
        assert!(!app.leave_investigation(), "there is none to leave");

        app.investigate(&client);
        let is_running = |app: &App| app.investigation.as_ref().unwrap().is_running();
        assert!(
            app.shows_investigation && !is_running(&app),
            "as it was left"
        );
        app.investigate(&client);
        assert!(is_running(&app), "asked again");

        let current = app.selected_problem().unwrap();
        assert!(app.analysis.items.iter().any(|i| std::ptr::eq(i, current)));
        let kept = Plan::Threads {
            jid: "a".into(),
            vertex: "v".into(),
        };
        app.investigation.as_mut().unwrap().plan = kept.clone();
        app.analysis.items.clear();
        assert_eq!(
            app.investigation_plan(),
            Some(kept),
            "the problem has passed"
        );
        app.update_analysis(Instant::now());
        app.leave_investigation();
        app.leave_investigation();
        let long_ago = Instant::now().checked_sub(FOUND_IS_KEPT).unwrap();
        app.investigation.as_mut().unwrap().updated = long_ago;
        app.investigate(&client);
        assert!(is_running(&app), "what was found is too old");

        app.leave_investigation();
        app.leave_investigation();
        app.analysis_table.select_next();
        app.investigate(&client);
        assert_ne!(jid(&app), first);
    }

    #[test]
    fn views_go_round_in_both_directions() {
        for view in [View::Jobs, View::Cluster, View::Analysis] {
            let there_and_back = view.step(true).and_then(|next| next.step(false)).unwrap();
            assert_eq!(
                std::mem::discriminant(&there_and_back),
                std::mem::discriminant(&view)
            );
        }
        assert!(View::JobDetail(watch("a")).step(true).is_none());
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
                first_row: 0,
            })
        );
    }

    /// A job open on its Graph page and drawn once: v1 feeds v2 and v3, which feed v4.
    fn app_on_graph(size: (u16, u16)) -> App {
        let section = JobSection::Graph;
        let mut loaded = snapshot(
            None,
            Some((
                Watch {
                    section,
                    ..watch("a")
                },
                "RUNNING",
            )),
        );
        if let Some(Ok(job)) = loaded.watched.as_mut().map(|w| w.loaded.as_mut()) {
            let inputs: [&[&str]; 4] = [&[], &["v1"], &["v1"], &["v2", "v3"]];
            for (id, inputs) in ["v1", "v2", "v3", "v4"].into_iter().zip(inputs) {
                job.detail.vertices.push(Vertex {
                    id: id.into(),
                    ..Default::default()
                });
                job.detail.plan.nodes.push(api::PlanNode {
                    id: id.into(),
                    inputs: inputs
                        .iter()
                        .map(|input| api::PlanInput {
                            id: (*input).into(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                });
            }
        }
        let mut app = app();
        app.started = None;
        app.open(Watch {
            section,
            ..watch("a")
        });
        app.apply(Ok(loaded));
        draw(&mut app, size);
        app
    }

    fn draw(app: &mut App, size: (u16, u16)) {
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(size.0, size.1)).unwrap();
        terminal.draw(|frame| ui::draw(frame, app)).unwrap();
    }

    /// Draws the app and returns where each of the texts starts on the screen.
    fn drawn<const N: usize>(app: &mut App, size: (u16, u16), texts: [&str; N]) -> [(u16, u16); N] {
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(size.0, size.1)).unwrap();
        terminal.draw(|frame| ui::draw(frame, app)).unwrap();
        let buffer = terminal.backend().buffer().clone();
        let rows: Vec<String> = (0..size.1)
            .map(|y| (0..size.0).map(|x| buffer[(x, y)].symbol()).collect())
            .collect();
        texts.map(|text| {
            let found = rows.iter().zip(0..).find_map(|(row, y)| {
                let column = row.find(text).map(|at| row[..at].chars().count());
                Some((u16::try_from(column?).unwrap(), y))
            });
            found.unwrap_or_else(|| panic!("no {text} in {rows:#?}"))
        })
    }

    fn mouse(kind: MouseEventKind, (column, row): (u16, u16)) -> MouseEvent {
        MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        }
    }

    fn click(app: &mut App, at: (u16, u16)) -> Vec<KeyCode> {
        app.take_mouse(mouse(MouseEventKind::Down(MouseButton::Left), at))
    }

    #[test]
    fn a_click_selects_a_card_and_a_second_one_opens_it() {
        let mut app = app_on_graph((120, 40));
        let [second, dot] = drawn(&mut app, (120, 40), ["#2 ", "● ●"]);

        assert_eq!(click(&mut app, second), []);
        assert_eq!(app.detail_table.selected(), Some(1));
        assert_eq!(
            click(&mut app, second),
            [KeyCode::Enter],
            "as the key opens it"
        );
        // The first dot on the map is the first vertex.
        assert_eq!(click(&mut app, dot), []);
        assert_eq!(app.detail_table.selected(), Some(0));
    }

    #[test]
    fn a_click_on_a_tab_leads_there() {
        let mut app = app_on_graph((120, 40));
        let [section, page] = drawn(&mut app, (120, 40), ["2 Checkpoints", "Data Skew"]);

        assert_eq!(click(&mut app, section), [KeyCode::Char('2')], "its number");
        assert_eq!(click(&mut app, page), []);
        assert!(matches!(&app.view, View::JobDetail(w) if w.section == JobSection::Skew));

        app.open_with_vertex(JobSection::Vertices);
        let mut loaded = app.snapshot.take().unwrap();
        loaded.watched.as_mut().unwrap().watch.section = JobSection::Vertices;
        app.snapshot = Some(loaded);
        let [tab] = drawn(&mut app, (120, 40), ["SubTasks"]);
        assert_eq!(click(&mut app, tab), []);
        assert_eq!(app.vertex_tab, VertexTab::SubTasks);
    }

    #[test]
    fn a_click_chooses_the_metrics_and_starts_a_filter() {
        let mut app = app_on_graph((120, 40));
        app.open_with_vertex(JobSection::Vertices);
        app.vertex_tab = VertexTab::Metrics;
        let mut loaded = app.snapshot.take().unwrap();
        loaded.watched.as_mut().unwrap().watch.section = JobSection::Vertices;
        app.snapshot = Some(loaded);
        let [custom, all, filter] = drawn(&mut app, (120, 40), ["custom", "all", "/ words"]);

        assert_eq!(click(&mut app, custom), []);
        assert_eq!(app.metric_choice, MetricChoice::Custom);
        assert_eq!(click(&mut app, all), []);
        assert_eq!(app.metric_choice, MetricChoice::Named(String::new()));
        assert_eq!(
            click(&mut app, filter),
            [KeyCode::Char('/')],
            "as the key does"
        );
    }

    #[test]
    fn the_mouse_is_left_alone_after_it_was_handed_back() {
        let mut app = app_on_graph((120, 40));
        let [second] = drawn(&mut app, (120, 40), ["#2 "]);
        app.leaves_mouse = true;
        assert_eq!(click(&mut app, second), []);
        assert_eq!(app.detail_table.selected(), Some(0));
    }

    #[test]
    fn a_click_moves_between_the_views_and_selects_a_row() {
        let mut app = app_with_jobs(&[("a", "RUNNING"), ("b", "RUNNING")]);
        app.started = None;
        app.table.select(Some(0));
        let [second, cluster] = drawn(&mut app, (120, 30), ["b  ", " Cluster "]);
        let second = (second.0, second.1);

        assert_eq!(click(&mut app, second), []);
        assert_eq!(app.table.selected(), Some(1));
        assert_eq!(click(&mut app, second), [KeyCode::Enter]);
        assert_eq!(
            click(&mut app, (second.0, second.1 + 3)),
            [],
            "no row there"
        );
        assert_eq!(app.table.selected(), Some(1));

        assert_eq!(click(&mut app, cluster), []);
        assert!(matches!(app.view, View::Cluster));
    }

    #[test]
    fn the_wheel_moves_the_selection_over_rows_and_else_the_text() {
        let mut app = app_on_graph((120, 40));
        let [card, detail] = drawn(&mut app, (120, 40), ["#1 ", "enter for its"]);
        let down = |at| mouse(MouseEventKind::ScrollDown, at);
        let up = |at| mouse(MouseEventKind::ScrollUp, at);

        assert_eq!(app.take_mouse(down(card)), [KeyCode::Down]);
        assert_eq!(app.take_mouse(up(card)), [KeyCode::Up]);
        assert_eq!(app.take_mouse(down((detail.0, detail.1 + 2))), []);
        assert_eq!(app.panel_scroll.top, 3);
        assert_eq!(app.take_mouse(up((detail.0, detail.1 + 2))), []);
        assert_eq!(app.panel_scroll.top, 0);
    }

    #[test]
    fn the_mouse_does_nothing_while_something_is_typed_or_the_start_shows() {
        let mut app = app_on_graph((120, 40));
        let [second] = drawn(&mut app, (120, 40), ["#2 "]);
        app.metric_input = Some(TypedFilter {
            text: String::new(),
            before: MetricChoice::default(),
            changed_at: None,
        });
        assert_eq!(click(&mut app, second), []);
        assert_eq!(app.detail_table.selected(), Some(0));
        app.metric_input = None;
        app.started = Some(Instant::now());
        assert_eq!(click(&mut app, second), []);
        assert_eq!(app.detail_table.selected(), Some(0));
    }

    #[test]
    fn a_job_opens_on_its_graph() {
        let mut app = app_with_jobs(&[("a", "RUNNING")]);
        app.table.select(Some(0));
        app.open_selected_job();
        assert!(
            matches!(&app.view, View::JobDetail(w) if w.jid == "a" && w.section == JobSection::Graph)
        );
    }

    #[test]
    fn keys_move_between_the_cards_of_the_graph_and_open_one() {
        let mut app = app_on_graph((120, 40));
        let selected = |app: &App| app.detail_table.selected();
        assert_eq!(selected(&app), Some(0));

        assert!(app.take_graph_key(KeyCode::Right));
        assert_eq!(selected(&app), Some(1));
        assert!(app.take_graph_key(KeyCode::Char('j')));
        assert_eq!(selected(&app), Some(2));
        assert!(app.take_graph_key(KeyCode::Char('l')));
        assert_eq!(selected(&app), Some(3));
        assert!(
            app.take_graph_key(KeyCode::Right),
            "nothing reads from the last one"
        );
        assert_eq!(selected(&app), Some(3));
        assert!(
            app.take_graph_key(KeyCode::Char('h')),
            "left is not back here"
        );
        assert_eq!(selected(&app), Some(1));
        assert!(!app.take_graph_key(KeyCode::Esc));
        assert!(
            app.take_graph_key(KeyCode::Char('f')),
            "stops the flow on the lines"
        );
        assert!(app.graph.is_still);
        assert!(app.take_graph_key(KeyCode::Char('f')));
        assert!(!app.graph.is_still);

        assert!(app.take_graph_key(KeyCode::Enter));
        assert!(matches!(&app.view, View::JobDetail(w) if w.section == JobSection::Vertices));
        assert_eq!(selected(&app), Some(1), "the vertex that was selected");
        assert!(
            !app.take_graph_key(KeyCode::Right),
            "only on the Graph page"
        );

        app.detail_table.select(Some(2));
        app.open_with_vertex(JobSection::Graph);
        assert!(matches!(&app.view, View::JobDetail(w) if w.section == JobSection::Graph));
        assert_eq!(selected(&app), Some(2));
    }

    #[test]
    fn the_list_of_the_graph_scrolls_and_takes_the_place_of_cards_that_do_not_fit() {
        let mut app = app_on_graph((120, 40));
        assert!(app.graph.has_cards());
        assert!(!app.is_text(JobSection::Graph));

        assert!(app.take_graph_key(KeyCode::Char('m')));
        draw(&mut app, (120, 40));
        assert!(!app.graph.has_cards());
        assert!(app.is_text(JobSection::Graph));
        assert!(
            !app.take_graph_key(KeyCode::Down),
            "scrolls as any other text"
        );
        assert!(app.take_graph_key(KeyCode::Char('m')));
        draw(&mut app, (120, 40));
        assert!(app.graph.has_cards());

        draw(&mut app, (120, 16));
        assert!(!app.graph.has_cards(), "too low for a card and the detail");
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
    fn the_values_of_metrics_are_loaded_from_a_row_that_moves_in_steps() {
        let mut app = app();
        app.open(watch("a"));
        app.vertex_tab = VertexTab::Metrics;
        let mut opened = snapshot(None, Some((watch("a"), "RUNNING")));
        let job = opened.watched.as_mut().unwrap().loaded.as_mut().unwrap();
        job.detail.vertices = vec![Vertex {
            id: "v".into(),
            ..Default::default()
        }];
        app.apply(Ok(opened));
        app.detail_table.select(Some(0));
        let mut first_row = |top| {
            app.panel_scroll.top = top;
            app.panel_watch().unwrap().first_row
        };

        assert_eq!([0, 9, 10, 37].map(&mut first_row), [0, 0, 10, 30]);
        app.vertex_tab = VertexTab::SubTasks;
        assert_eq!(app.panel_watch().unwrap().first_row, 0);
    }

    #[test]
    fn metric_history_starts_over_after_another_tab_was_open() {
        let mut app = app();
        app.open(watch("a"));
        app.vertex_tab = VertexTab::Metrics;
        let sample = |value| {
            let mut opened = snapshot(None, Some((watch("a"), "RUNNING")));
            let job = opened.watched.as_mut().unwrap().loaded.as_mut().unwrap();
            let metric = api::VertexMetric {
                name: "busy".into(),
                max: Some(value),
                sum: Some(value),
            };
            job.panel = Some(api::LoadedPanel {
                watch: PanelWatch {
                    vertex_id: "v".into(),
                    tab: PanelTab::Metrics(MetricChoice::Usual),
                    first_row: 0,
                },
                data: Ok(PanelData::Metrics(api::VertexMetrics {
                    metrics: vec![metric],
                    ..Default::default()
                })),
            });
            opened
        };
        app.apply(Ok(sample(1.0)));
        app.apply(Ok(sample(2.0)));
        assert_eq!(app.metric_history.of("busy").len(), 2);

        app.vertex_tab = VertexTab::SubTasks;
        app.apply(Ok(snapshot(None, Some((watch("a"), "RUNNING")))));
        app.vertex_tab = VertexTab::Metrics;
        app.apply(Ok(sample(3.0)));
        assert_eq!(app.metric_history.of("busy").len(), 1);
    }

    #[test]
    fn a_typed_metric_filter_applies_once_the_typing_pauses() {
        let mut app = app();
        let start = Instant::now();
        let at = |millis| start + Duration::from_millis(millis);
        app.type_filter(KeyCode::Char('x').into(), start);
        assert_eq!(app.metric_choice, MetricChoice::Usual);

        app.metric_choice = MetricChoice::Custom;
        app.start_filter();
        assert_eq!(app.metric_choice, MetricChoice::Named(String::new()));

        app.type_filter(KeyCode::Char('i').into(), at(0));
        app.type_filter(KeyCode::Char('q').into(), at(100));
        app.type_filter(
            KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL),
            at(150),
        );
        app.type_filter(KeyCode::Backspace.into(), at(200));
        app.type_filter(KeyCode::Char('n').into(), at(300));
        app.apply_typed_filter(at(500));
        assert_eq!(app.metric_choice, MetricChoice::Named(String::new()));
        app.apply_typed_filter(at(550));
        assert_eq!(app.metric_choice, MetricChoice::Named("in".into()));

        app.panel_scroll.top = 7;
        app.type_filter(KeyCode::Char(' ').into(), at(600));
        app.type_filter(KeyCode::Enter.into(), at(610));
        assert_eq!(app.metric_choice, MetricChoice::Named("in".into()));
        assert!(app.metric_input.is_none());
        assert_eq!(app.panel_scroll.top, 7);

        app.start_filter();
        assert_eq!(app.metric_input.as_ref().unwrap().text, "in");
        app.type_filter(KeyCode::Char('x').into(), at(700));
        app.apply_typed_filter(at(1000));
        assert_eq!(app.metric_choice, MetricChoice::Named("inx".into()));
        assert_eq!(app.panel_scroll.top, 0);
        app.type_filter(KeyCode::Esc.into(), at(1100));
        assert_eq!(app.metric_choice, MetricChoice::Named("in".into()));
        assert!(app.metric_input.is_none());
    }

    #[test]
    fn m_goes_through_the_usual_the_custom_and_all_metrics() {
        let seen: Vec<MetricChoice> =
            std::iter::successors(Some(MetricChoice::Usual), |choice| Some(choice.next()))
                .take(4)
                .collect();

        assert_eq!(
            seen,
            [
                MetricChoice::Usual,
                MetricChoice::Custom,
                MetricChoice::Named(String::new()),
                MetricChoice::Usual
            ]
        );
        assert_eq!(
            MetricChoice::Named("lag".into()).next(),
            MetricChoice::Usual
        );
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
