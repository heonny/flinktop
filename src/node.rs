use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::widgets::TableState;

use crate::api::{Client, LogFile, Node, NodeContent, NodeTab};
use crate::viewer::TextViewer;

/// The files and threads of one JobManager or TaskManager. Its content is fetched on
/// demand rather than on every refresh: Flink serves a log whole, so re-reading it every
/// few seconds would cost a full download each time.
pub struct NodeView {
    pub node: Node,
    pub tab: NodeTab,
    pub body: NodeBody,
    pub files: TableState,
    /// What was typed after `/`, until Enter or Esc.
    pub search_input: Option<String>,
    fetching: bool,
    fetched_at: Option<Instant>,
}

pub enum NodeBody {
    Loading,
    Failed(String),
    Text {
        viewer: TextViewer,
        total_bytes: u64,
    },
    Files(Vec<LogFile>),
}

pub struct FetchRequest {
    node: Node,
    tab: NodeTab,
}

pub struct Fetched {
    node: Node,
    tab: NodeTab,
    content: Result<NodeContent, String>,
}

pub enum KeyOutcome {
    Handled,
    Back,
    Refresh,
}

const TAB_ORDER: [NodeTab; 4] = [
    NodeTab::Log,
    NodeTab::Stdout,
    NodeTab::LogList,
    NodeTab::ThreadDump,
];

impl NodeView {
    pub fn open(node: Node, fetches: &Sender<FetchRequest>) -> Self {
        let mut view = Self {
            node,
            tab: NodeTab::Log,
            body: NodeBody::Loading,
            files: TableState::default(),
            search_input: None,
            fetching: false,
            fetched_at: None,
        };
        view.fetch(fetches);
        view
    }

    /// Position of the current tab in the tab bar; a file opened from the log list
    /// stays under Log List.
    pub fn tab_index(&self) -> usize {
        match self.tab {
            NodeTab::Log => 0,
            NodeTab::Stdout => 1,
            NodeTab::LogList | NodeTab::LogFile(_) => 2,
            NodeTab::ThreadDump => 3,
        }
    }

    pub fn apply(&mut self, fetched: Fetched) {
        if fetched.node != self.node || fetched.tab != self.tab {
            return;
        }
        self.fetching = false;
        self.fetched_at = Some(Instant::now());
        let previous = std::mem::replace(&mut self.body, NodeBody::Loading);
        self.body = match (previous, fetched.content) {
            (NodeBody::Text { mut viewer, .. }, Ok(NodeContent::Text(text))) => {
                viewer.replace_text(text.text);
                viewer.notice = None;
                NodeBody::Text {
                    viewer,
                    total_bytes: text.total_bytes,
                }
            }
            (_, Ok(NodeContent::Text(text))) => {
                let mut viewer = TextViewer::new(text.text);
                // Logs are read from their latest lines, but a thread dump has no
                // newest end, so it opens at its first thread.
                if self.tab == NodeTab::ThreadDump {
                    viewer.scroll_to_top();
                }
                NodeBody::Text {
                    viewer,
                    total_bytes: text.total_bytes,
                }
            }
            (_, Ok(NodeContent::Files(files))) => {
                let row = files
                    .len()
                    .checked_sub(1)
                    .map(|last| self.files.selected().unwrap_or(0).min(last));
                self.files.select(row);
                NodeBody::Files(files)
            }
            // A failed reload keeps the text already on screen and says why.
            (
                NodeBody::Text {
                    mut viewer,
                    total_bytes,
                },
                Err(error),
            ) => {
                viewer.notice = Some(error);
                NodeBody::Text {
                    viewer,
                    total_bytes,
                }
            }
            (_, Err(error)) => NodeBody::Failed(error),
        };
    }

    /// Asks for the text again once per `interval` while following it.
    pub fn poll_follow(&mut self, interval: Duration, fetches: &Sender<FetchRequest>) {
        let following = matches!(&self.body, NodeBody::Text { viewer, .. } if viewer.follow);
        if following && !self.fetching && self.fetched_at.is_none_or(|at| at.elapsed() >= interval)
        {
            self.fetch(fetches);
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent, fetches: &Sender<FetchRequest>) -> KeyOutcome {
        let code = key.code;
        if let Some(input) = &mut self.search_input {
            match code {
                KeyCode::Esc => self.search_input = None,
                KeyCode::Enter => {
                    let query = self.search_input.take().unwrap_or_default();
                    if let NodeBody::Text { viewer, .. } = &mut self.body {
                        viewer.start_search(&query);
                    }
                }
                KeyCode::Backspace => {
                    input.pop();
                }
                KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    input.push(ch)
                }
                _ => {}
            }
            return KeyOutcome::Handled;
        }
        match code {
            KeyCode::Esc | KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h') => {
                if code == KeyCode::Esc
                    && let NodeBody::Text { viewer, .. } = &mut self.body
                    && viewer.search.is_some()
                {
                    viewer.search = None;
                    viewer.notice = None;
                    return KeyOutcome::Handled;
                }
                if matches!(self.tab, NodeTab::LogFile(_)) {
                    self.show_tab(NodeTab::LogList, fetches);
                    return KeyOutcome::Handled;
                }
                return KeyOutcome::Back;
            }
            KeyCode::Tab => {
                let next = TAB_ORDER[(self.tab_index() + 1) % TAB_ORDER.len()].clone();
                self.show_tab(next, fetches);
                return KeyOutcome::Handled;
            }
            KeyCode::Char(digit @ '1'..='4') => {
                let tab = TAB_ORDER[usize::from(digit as u8 - b'1')].clone();
                if tab != self.tab {
                    self.show_tab(tab, fetches);
                }
                return KeyOutcome::Handled;
            }
            KeyCode::Char('r') => {
                self.fetch(fetches);
                return KeyOutcome::Refresh;
            }
            _ => {}
        }
        let mut open_file = None;
        match &mut self.body {
            NodeBody::Files(files) => match code {
                KeyCode::Down | KeyCode::Char('j') => self.files.select_next(),
                KeyCode::Up | KeyCode::Char('k') => self.files.select_previous(),
                KeyCode::Enter | KeyCode::Right | KeyCode::Char('l') => {
                    open_file = self
                        .files
                        .selected()
                        .and_then(|row| files.get(row))
                        .map(|file| file.name.clone());
                }
                _ => {}
            },
            NodeBody::Text { viewer, .. } => match code {
                KeyCode::Down | KeyCode::Char('j') => viewer.scroll_by(1),
                KeyCode::Up | KeyCode::Char('k') => viewer.scroll_by(-1),
                KeyCode::PageDown | KeyCode::Char(' ') => viewer.page(1),
                KeyCode::PageUp => viewer.page(-1),
                KeyCode::Home | KeyCode::Char('g') => viewer.scroll_to_top(),
                KeyCode::End | KeyCode::Char('G') => viewer.scroll_to_end(),
                KeyCode::Char('/') => self.search_input = Some(String::new()),
                KeyCode::Char('n') => viewer.find(true),
                KeyCode::Char('N') => viewer.find(false),
                KeyCode::Char('f') => {
                    viewer.follow = !viewer.follow;
                    if viewer.follow {
                        viewer.scroll_to_end();
                        self.fetched_at = None;
                    }
                }
                _ => {}
            },
            NodeBody::Loading | NodeBody::Failed(_) => {}
        }
        if let Some(name) = open_file {
            self.show_tab(NodeTab::LogFile(name), fetches);
        }
        KeyOutcome::Handled
    }

    fn show_tab(&mut self, tab: NodeTab, fetches: &Sender<FetchRequest>) {
        self.tab = tab;
        self.body = NodeBody::Loading;
        self.search_input = None;
        self.fetch(fetches);
    }

    fn fetch(&mut self, fetches: &Sender<FetchRequest>) {
        self.fetching = true;
        let _ = fetches.send(FetchRequest {
            node: self.node.clone(),
            tab: self.tab.clone(),
        });
    }
}

/// Runs node fetches apart from the poller, so a large log never delays the overview.
pub fn spawn_fetcher(client: Client) -> (Receiver<Fetched>, Sender<FetchRequest>) {
    let (result_tx, result_rx) = mpsc::channel();
    let (request_tx, request_rx) = mpsc::channel::<FetchRequest>();
    thread::spawn(move || {
        while let Ok(first) = request_rx.recv() {
            // Only the newest request matters: the view has moved past the others.
            let request = request_rx.try_iter().last().unwrap_or(first);
            let content = client.node_content(&request.node, &request.tab);
            let fetched = Fetched {
                node: request.node,
                tab: request.tab,
                content,
            };
            if result_tx.send(fetched).is_err() {
                return;
            }
        }
    });
    (result_rx, request_tx)
}
