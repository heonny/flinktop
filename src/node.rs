mod pages;

use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui::widgets::TableState;

use pages::NodeHistory;

use crate::api::{Client, LogFile, Node, NodeContent, NodeTab, NodeText, Profile, printable};
use crate::viewer::TextViewer;

/// One JobManager or TaskManager. Its content is fetched on demand rather than on every
/// refresh: Flink serves a log whole, so re-reading it every few seconds would cost a full
/// download each time. Only the metrics are small and change all the time.
pub struct NodeView {
    pub node: Node,
    pub tab: NodeTab,
    pub body: NodeBody,
    pub files: TableState,
    /// What was typed after `/`, until Enter or Esc.
    pub search_input: Option<String>,
    fetching: bool,
    fetched_at: Option<Instant>,
    /// The notice under the text comes from the last reload and not from a search.
    reload_failed: bool,
    history: NodeHistory,
}

pub enum NodeBody {
    Loading,
    Failed(String),
    Text {
        viewer: TextViewer,
        total_bytes: u64,
    },
    /// With the profiler's results, or `None` when there are none to be had.
    Files(Vec<LogFile>, Option<Vec<Profile>>),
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
            reload_failed: false,
            history: NodeHistory::default(),
        };
        view.fetch(fetches);
        view
    }

    /// Position of the current tab in the tab bar; a file opened from the log list
    /// stays under Log List.
    pub fn tab_index(&self) -> usize {
        let listed = match &self.tab {
            NodeTab::LogFile(_) => &NodeTab::LogList,
            tab => tab,
        };
        let tabs = NodeTab::all(&self.node);
        tabs.iter().position(|tab| tab == listed).unwrap_or(0)
    }

    pub fn apply(&mut self, fetched: Fetched) {
        if fetched.node != self.node || fetched.tab != self.tab {
            return;
        }
        self.fetching = false;
        self.fetched_at = Some(Instant::now());
        let previous = std::mem::replace(&mut self.body, NodeBody::Loading);
        let content = fetched
            .content
            .map(|content| as_text(content, &mut self.history));
        self.body = match (previous, content) {
            (NodeBody::Text { mut viewer, .. }, Ok(TextOrFiles::Text(text))) => {
                viewer.replace_text(text.text);
                // A reload by itself must not wipe "not found" before it is read; the notice
                // of a failed one has done its job.
                if self.tab != NodeTab::Metrics || self.reload_failed {
                    viewer.notice = None;
                }
                self.reload_failed = false;
                NodeBody::Text {
                    viewer,
                    total_bytes: text.total_bytes,
                }
            }
            (_, Ok(TextOrFiles::Text(text))) => {
                let mut viewer = TextViewer::new(text.text);
                if !self.tab.is_log() {
                    viewer.scroll_to_top();
                }
                NodeBody::Text {
                    viewer,
                    total_bytes: text.total_bytes,
                }
            }
            (_, Ok(TextOrFiles::Files(files, profiles))) => {
                let row = files
                    .len()
                    .checked_sub(1)
                    .map(|last| self.files.selected().unwrap_or(0).min(last));
                self.files.select(row);
                NodeBody::Files(files, profiles)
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
                self.reload_failed = true;
                NodeBody::Text {
                    viewer,
                    total_bytes,
                }
            }
            (_, Err(error)) => NodeBody::Failed(error),
        };
    }

    /// Asks again once per `interval` while following a text, and always for metrics.
    pub fn poll(&mut self, interval: Duration, fetches: &Sender<FetchRequest>) {
        let following = matches!(&self.body, NodeBody::Text { viewer, .. } if viewer.follow);
        let is_live = following || self.tab == NodeTab::Metrics;
        if is_live && !self.fetching && self.fetched_at.is_none_or(|at| at.elapsed() >= interval) {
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
                let tabs = NodeTab::all(&self.node);
                let next = &tabs[(self.tab_index() + 1) % tabs.len()];
                self.show_tab(next.clone(), fetches);
                return KeyOutcome::Handled;
            }
            KeyCode::Char(digit @ '1'..='9') => {
                let tab = NodeTab::all(&self.node).get(usize::from(digit as u8 - b'1'));
                if let Some(tab) = tab.filter(|tab| **tab != self.tab) {
                    self.show_tab(tab.clone(), fetches);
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
            NodeBody::Files(files, _) => match code {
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
                KeyCode::Char('f') if self.tab.can_follow() => {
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
        self.history = NodeHistory::default();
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

enum TextOrFiles {
    Text(NodeText),
    Files(Vec<LogFile>, Option<Vec<Profile>>),
}

/// Metrics are also added to `history`.
fn as_text(content: NodeContent, history: &mut NodeHistory) -> TextOrFiles {
    let text = match content {
        NodeContent::Text(text) => return TextOrFiles::Text(text),
        NodeContent::Files(files, profiles) => return TextOrFiles::Files(files, profiles),
        NodeContent::Configuration(options) => pages::configuration(&options),
        NodeContent::Environment(environment, jars) => {
            pages::environment(&environment, jars.as_deref())
        }
        NodeContent::Metrics(metrics) => {
            history.record(&metrics);
            pages::metrics(&metrics, history)
        }
    };
    let text = printable(&text);
    TextOrFiles::Text(NodeText {
        total_bytes: text.len() as u64,
        text,
    })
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::NodeMetrics;

    fn view(node: Node) -> (NodeView, Sender<FetchRequest>, Receiver<FetchRequest>) {
        let (fetches, requests) = mpsc::channel();
        (NodeView::open(node, &fetches), fetches, requests)
    }

    fn press(view: &mut NodeView, code: KeyCode, fetches: &Sender<FetchRequest>) {
        view.handle_key(KeyEvent::new(code, KeyModifiers::NONE), fetches);
    }

    #[test]
    fn each_kind_of_node_has_its_own_tabs() {
        let (mut jobmanager, fetches, _requests) = view(Node::JobManager);
        press(&mut jobmanager, KeyCode::Char('5'), &fetches);
        assert_eq!(jobmanager.tab, NodeTab::Configuration);
        press(&mut jobmanager, KeyCode::Char('7'), &fetches);
        assert_eq!(jobmanager.tab, NodeTab::Metrics);
        press(&mut jobmanager, KeyCode::Tab, &fetches);
        assert_eq!(jobmanager.tab, NodeTab::Log);

        let (mut taskmanager, fetches, _requests) = view(Node::TaskManager("a".into()));
        press(&mut taskmanager, KeyCode::Char('5'), &fetches);
        assert_eq!(taskmanager.tab, NodeTab::Metrics);
        press(&mut taskmanager, KeyCode::Char('6'), &fetches);
        assert_eq!(taskmanager.tab, NodeTab::Metrics, "no such tab");
    }

    #[test]
    fn a_failed_reload_keeps_the_metrics_and_a_good_one_keeps_a_search_notice() {
        let (mut view, fetches, _requests) = view(Node::JobManager);
        press(&mut view, KeyCode::Char('7'), &fetches);
        let mut answer = |content| {
            view.apply(Fetched {
                node: Node::JobManager,
                tab: NodeTab::Metrics,
                content,
            });
            let NodeBody::Text { viewer, .. } = &mut view.body else {
                panic!("the metrics are gone");
            };
            let notice = viewer.notice.clone();
            viewer.layout(80, 10);
            viewer.start_search("nonsense");
            (viewer.text().contains("Heap"), notice)
        };
        let metrics = || Ok(NodeContent::Metrics(NodeMetrics::default()));

        assert_eq!(answer(metrics()), (true, None));
        let not_found = Some("not found: nonsense".to_owned());
        assert_eq!(answer(metrics()), (true, not_found));
        let failed = Err("timed out".to_owned());
        assert_eq!(answer(failed), (true, Some("timed out".to_owned())));
        assert_eq!(answer(metrics()), (true, None));
    }

    #[test]
    fn follows_only_what_changes() {
        for (key, follows) in [('1', true), ('4', true), ('5', false), ('7', false)] {
            let (mut view, fetches, _requests) = view(Node::JobManager);
            press(&mut view, KeyCode::Char(key), &fetches);
            view.body = NodeBody::Text {
                viewer: TextViewer::new("text".into()),
                total_bytes: 4,
            };
            press(&mut view, KeyCode::Char('f'), &fetches);
            let NodeBody::Text { viewer, .. } = &view.body else {
                unreachable!("set above");
            };
            assert_eq!(viewer.follow, follows, "tab {key}");
        }
    }

    #[test]
    fn reloads_metrics_by_itself_even_after_an_error_but_not_the_configuration() {
        let (mut view, fetches, requests) = view(Node::JobManager);
        let mut answer = |key, tab: NodeTab, content| {
            press(&mut view, KeyCode::Char(key), &fetches);
            view.apply(Fetched {
                node: Node::JobManager,
                tab,
                content,
            });
            requests.try_iter().count();
            view.poll(Duration::ZERO, &fetches);
            requests.try_iter().count()
        };

        let not_yet = Err("not collected yet".to_owned());
        assert_eq!(answer('7', NodeTab::Metrics, not_yet), 1);
        let metrics = Ok(NodeContent::Metrics(NodeMetrics::default()));
        assert_eq!(answer('7', NodeTab::Metrics, metrics), 1);
        let options = Ok(NodeContent::Configuration(Default::default()));
        assert_eq!(answer('5', NodeTab::Configuration, options), 0);
    }
}
