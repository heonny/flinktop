mod api;
mod ui;

use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use ratatui::DefaultTerminal;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::widgets::TableState;

use api::{
    CheckpointEntry, Client, ExceptionEntry, Focus, Job, JobSection, SectionData, Snapshot, Vertex,
    Watch, WatchedJob,
};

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
    TaskManagers,
    JobDetail(Watch),
}

pub struct App {
    pub url: String,
    pub view: View,
    pub snapshot: Option<Snapshot>,
    pub last_error: Option<String>,
    pub last_update: Option<Instant>,
    pub table: TableState,
    pub taskmanager_table: TableState,
    /// Selection in whichever table the open detail section shows.
    pub detail_table: TableState,
    /// First visible line of the panel under the vertex table; back to the top whenever
    /// the panel starts showing another vertex.
    pub panel_scroll: u16,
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

    fn open(&mut self, watch: Watch) -> PollerCommand {
        self.detail_table.select(Some(0));
        self.panel_scroll = 0;
        self.show(View::JobDetail(watch))
    }

    fn show(&mut self, view: View) -> PollerCommand {
        let focus = match &view {
            View::Jobs => Focus::Jobs,
            View::TaskManagers => Focus::TaskManagers,
            View::JobDetail(watch) => Focus::Job(watch.clone()),
        };
        self.view = view;
        PollerCommand::Focus(focus)
    }

    fn apply(&mut self, result: PollResult) {
        match result {
            Ok(snapshot) => {
                let old_jobs = self.snapshot.as_ref().map_or(&[][..], |s| &s.jobs);
                let job_row =
                    follow_selection(self.table.selected(), old_jobs, &snapshot.jobs, |a, b| {
                        a.jid == b.jid
                    });
                self.table.select(job_row);
                if let Some(Ok(new)) = &snapshot.taskmanagers {
                    let old = match self.snapshot.as_ref().and_then(|s| s.taskmanagers.as_ref()) {
                        Some(Ok(old)) => &old[..],
                        _ => &[],
                    };
                    let selected = self.taskmanager_table.selected();
                    let row = follow_selection(selected, old, new, |a, b| a.id == b.id);
                    self.taskmanager_table.select(row);
                }
                let detail_row = self.detail_selection_after(&snapshot);
                self.detail_table.select(detail_row);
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

    let mut app = App {
        url: args.url,
        view: View::Jobs,
        snapshot: None,
        last_error: None,
        last_update: None,
        table: TableState::default(),
        taskmanager_table: TableState::default(),
        detail_table: TableState::default(),
        panel_scroll: 0,
    };

    let mut terminal = ratatui::init();
    let outcome = run(&mut terminal, &mut app, &results, &commands);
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
        let mut focus = Focus::Jobs;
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

fn run(
    terminal: &mut DefaultTerminal,
    app: &mut App,
    results: &Receiver<PollResult>,
    commands: &Sender<PollerCommand>,
) -> anyhow::Result<()> {
    loop {
        while let Ok(result) = results.try_recv() {
            app.apply(result);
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
        if key.code == KeyCode::Char('q')
            || (key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL))
        {
            return Ok(());
        }
        let command = match (&app.view, key.code) {
            (_, KeyCode::Char('r')) => Some(PollerCommand::RefreshNow),
            (View::Jobs, KeyCode::Esc) => return Ok(()),
            (View::Jobs, KeyCode::Tab) => Some(app.show(View::TaskManagers)),
            (
                View::TaskManagers,
                KeyCode::Tab
                | KeyCode::Esc
                | KeyCode::Backspace
                | KeyCode::Left
                | KeyCode::Char('h'),
            ) => Some(app.show(View::Jobs)),
            (View::TaskManagers, KeyCode::Down | KeyCode::Char('j')) => {
                app.taskmanager_table.select_next();
                None
            }
            (View::TaskManagers, KeyCode::Up | KeyCode::Char('k')) => {
                app.taskmanager_table.select_previous();
                None
            }
            (View::Jobs, KeyCode::Down | KeyCode::Char('j')) => {
                app.table.select_next();
                None
            }
            (View::Jobs, KeyCode::Up | KeyCode::Char('k')) => {
                app.table.select_previous();
                None
            }
            (View::Jobs, KeyCode::Enter | KeyCode::Right | KeyCode::Char('l')) => app
                .selected_job()
                .map(|job| Watch {
                    jid: job.jid.clone(),
                    section: JobSection::Vertices,
                })
                .map(|watch| app.open(watch)),
            (
                View::JobDetail(_),
                KeyCode::Esc | KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h'),
            ) => Some(app.show(View::Jobs)),
            (View::JobDetail(_), KeyCode::Down | KeyCode::Char('j')) => {
                app.detail_table.select_next();
                app.panel_scroll = 0;
                None
            }
            (View::JobDetail(_), KeyCode::Up | KeyCode::Char('k')) => {
                app.detail_table.select_previous();
                app.panel_scroll = 0;
                None
            }
            (View::JobDetail(_), KeyCode::PageDown) => {
                app.panel_scroll = app.panel_scroll.saturating_add(PANEL_SCROLL_STEP);
                None
            }
            (View::JobDetail(_), KeyCode::PageUp) => {
                app.panel_scroll = app.panel_scroll.saturating_sub(PANEL_SCROLL_STEP);
                None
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
                (section != watch.section)
                    .then(|| Watch {
                        jid: watch.jid.clone(),
                        section,
                    })
                    .map(|watch| app.open(watch))
            }
            _ => None,
        };
        if let Some(command) = command {
            let _ = commands.send(command);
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
