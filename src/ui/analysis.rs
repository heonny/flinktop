use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState, Wrap};

use super::advice::{plain, plain_labels};
use super::diagnosis::{push_groups, severity_style};
use super::{MUTED, Scroll, clamp_scroll, column_widths, ellipsize, fitted_row};
use crate::Lang;
use crate::analysis::{Analysis, Item, Origin};

/// Enough for a problem in full on a terminal of 80 columns; it scrolls.
const PANEL: u16 = 12;

/// The number of problems, and `…` while there may be more.
pub fn tab_title(analysis: &Analysis) -> Line<'static> {
    let mut spans = vec![Span::raw(" Analysis ")];
    let count = analysis.problems().count();
    if let Some(worst) = analysis.problems().next() {
        spans.push(Span::styled(
            format!("●{count}"),
            severity_style(worst.severity),
        ));
    }
    if !analysis.is_complete() {
        spans.push("…".fg(MUTED));
    } else if count == 0 && analysis.is_unclear() {
        spans.push("?".fg(MUTED));
    }
    if spans.len() > 1 {
        spans.push(" ".into());
    }
    Line::from(spans)
}

pub fn render(
    frame: &mut Frame,
    area: Rect,
    analysis: &Analysis,
    lang: Lang,
    selection: &mut TableState,
    scroll: &mut Scroll,
) {
    let [summary, content] =
        Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(area);
    let line = summary_line(analysis, lang);
    frame.render_widget(
        Line::from(ellipsize(line.into(), summary.width.into())),
        summary,
    );
    if analysis.items.is_empty() {
        let text = nothing_found(analysis, lang);
        let text = Paragraph::new(text)
            .wrap(Wrap { trim: true })
            .block(Block::bordered());
        frame.render_widget(text, content);
        return;
    }
    let [table_area, panel] = Layout::vertical([
        Constraint::Fill(1),
        Constraint::Length(PANEL.min(content.height / 2)),
    ])
    .areas(content);
    let table = problems_table(&analysis.items, lang, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    super::record_rows(table_area, selection, analysis.items.len());

    let selected = selection.selected();
    let Some(item) = selected.and_then(|row| analysis.items.get(row)) else {
        return;
    };
    let lines = details(item, lang, panel.width.saturating_sub(2).into());
    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    let title = match &item.origin {
        Origin::Job { name, state, .. } => format!(" {name}, {state} "),
        Origin::Node(finding) => format!(" {} ", finding.node.label()),
    };
    let mut block = Block::bordered().title(title);
    if let Some(range) = clamp_scroll(scroll, rows, panel.height.saturating_sub(2)) {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
    let text = Paragraph::new(lines).scroll((scroll.top, 0)).block(block);
    frame.render_widget(text, panel);
}

fn summary_line(analysis: &Analysis, lang: Lang) -> String {
    let count = analysis.problems().count();
    let Analysis {
        jobs, jobs_checked, ..
    } = analysis;
    let nodes = match (&analysis.nodes, lang) {
        (None, Lang::En) => "nodes not read yet".to_owned(),
        (None, Lang::Ko) => "노드는 아직 확인 전".to_owned(),
        (Some(Ok(nodes)), Lang::En) => format!("{nodes} nodes checked"),
        (Some(Ok(nodes)), Lang::Ko) => format!("노드 {nodes}개 확인"),
        (Some(Err(_)), Lang::En) => "nodes could not be read".to_owned(),
        (Some(Err(_)), Lang::Ko) => "노드는 읽지 못함".to_owned(),
    };
    let mut line = match lang {
        Lang::En => format!(
            " {count} problem{}, {jobs_checked} of {jobs} jobs checked, {nodes}",
            if count == 1 { "" } else { "s" }
        ),
        Lang::Ko => format!(" 문제 {count}건, job {jobs}개 중 {jobs_checked}개 확인, {nodes}"),
    };
    if analysis.is_outdated {
        line.insert_str(
            0,
            match lang {
                Lang::En => " Flink does not answer. Before that:",
                Lang::Ko => " Flink가 응답하지 않습니다. 그 전까지:",
            },
        );
    }
    if !analysis.unclear.is_empty() {
        let names = analysis.unclear.join(", ");
        line.push_str(&match lang {
            Lang::En => format!(", not everything could be read of {names}"),
            Lang::Ko => format!(", 일부를 읽지 못한 곳: {names}"),
        });
    }
    line
}

fn nothing_found(analysis: &Analysis, lang: Lang) -> Vec<Line<'static>> {
    if analysis.is_outdated {
        return vec![
            match lang {
                Lang::En => "Nothing can be checked until Flink answers again.",
                Lang::Ko => "Flink가 다시 응답할 때까지 확인할 수 없습니다.",
            }
            .into(),
        ];
    }
    let mut lines = Vec::new();
    lines.push(
        match (lang, analysis.is_complete(), analysis.is_unclear()) {
            (Lang::En, false, _) => "Nothing found so far. Still checking.",
            (Lang::Ko, false, _) => "아직 찾은 문제가 없습니다. 계속 확인하고 있습니다.",
            (Lang::En, true, true) => "No problem found, but not everything could be read.",
            (Lang::Ko, true, true) => "찾은 문제는 없지만, 읽지 못한 것이 있습니다.",
            (Lang::En, true, false) => "No problem found.",
            (Lang::Ko, true, false) => "문제를 찾지 못했습니다.",
        },
    );
    if analysis.watches_heartbeats {
        lines.push(match lang {
            Lang::En => "Whether every node responds takes 30 seconds to tell.",
            Lang::Ko => "모든 노드가 응답하는지 확인하는 데 30초가 걸립니다.",
        });
    }
    let mut lines: Vec<Line> = lines.into_iter().map(Line::from).collect();
    if let Some(Err(error)) = &analysis.nodes {
        lines.push(error.clone().fg(MUTED).into());
    }
    lines
}

fn problems_table<'a>(items: &'a [Item], lang: Lang, area: Rect) -> Table<'a> {
    let labels = plain_labels(lang);
    let widths = [
        Constraint::Length(1),
        Constraint::Length(24),
        Constraint::Fill(1),
    ];
    let columns = column_widths(area, &widths);
    let rows = items.iter().map(|item| {
        let what = plain(item, lang).what;
        let (mark, what) = match item.wait {
            None => {
                let style = severity_style(item.severity);
                (Span::styled("●", style), Span::raw(what))
            }
            Some(wait) => {
                let secs = wait.as_secs_f64().ceil();
                let text = match lang {
                    // Confirmed by the next look, which is seconds away.
                    Lang::En if wait.is_zero() => format!("Checking: {what}"),
                    Lang::Ko if wait.is_zero() => format!("확인하는 중: {what}"),
                    Lang::En => format!("Checking for {secs}s more: {what}"),
                    Lang::Ko => format!("{secs}초 더 확인하는 중: {what}"),
                };
                ("○".fg(MUTED), text.fg(MUTED))
            }
        };
        fitted_row([mark, item.origin.label().into(), what], &columns)
    });
    Table::new(rows, widths)
        .header(Row::new(["", labels.place, labels.problem]).bold())
        .block(Block::bordered())
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

fn details(item: &Item, lang: Lang, width: usize) -> Vec<Line<'static>> {
    let labels = plain_labels(lang);
    let plain = plain(item, lang);
    let one = |text: Option<String>| text.into_iter().collect::<Vec<_>>();
    let groups = [
        (labels.problem, vec![plain.what]),
        (labels.impact, vec![plain.impact.to_owned()]),
        (labels.first_step, one(plain.first_step)),
        (labels.evidence, plain.evidence),
        (labels.term, one(plain.term)),
    ];
    let mut lines = Vec::new();
    push_groups(&mut lines, &groups, width);
    lines
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;
    use crate::analysis::JobProblem;
    use crate::api::Node;
    use crate::diagnosis::{Finding, NodeFinding, NodeProblem, Severity};

    fn item(name: &str, problem: JobProblem, wait: Option<Duration>) -> Item {
        Item {
            origin: Origin::Job {
                jid: "a".into(),
                name: name.into(),
                state: "FAILED".into(),
                problem,
            },
            severity: Severity::Critical,
            wait,
        }
    }

    fn draw(analysis: &Analysis, lang: Lang) -> String {
        let mut terminal = Terminal::new(TestBackend::new(100, 24)).unwrap();
        let mut selection = TableState::default().with_selected(0);
        terminal
            .draw(|frame| {
                let area = frame.area();
                render(
                    frame,
                    area,
                    analysis,
                    lang,
                    &mut selection,
                    &mut Scroll::default(),
                );
            })
            .unwrap();
        // A wide character leaves the cell after it empty.
        let cells = terminal.backend().buffer().content();
        cells
            .iter()
            .map(|cell| cell.symbol())
            .collect::<String>()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn checked() -> Analysis {
        Analysis {
            jobs: 1,
            jobs_checked: 1,
            nodes: Some(Ok(2)),
            ..Analysis::default()
        }
    }

    #[test]
    fn all_is_well_only_once_everything_was_checked() {
        let title = |analysis: &Analysis| tab_title(analysis).to_string();
        assert_eq!(title(&checked()), " Analysis ");
        assert!(draw(&checked(), Lang::En).contains("No problem found."));

        for unfinished in [
            Analysis::default(),
            Analysis {
                jobs: 2,
                ..checked()
            },
            Analysis {
                nodes: None,
                ..checked()
            },
            Analysis {
                watches_heartbeats: true,
                ..checked()
            },
        ] {
            assert_eq!(title(&unfinished), " Analysis … ");
            assert!(draw(&unfinished, Lang::En).contains("Still checking"));
        }
        for unclear in [
            Analysis {
                unclear: vec!["orders".into()],
                ..checked()
            },
            Analysis {
                nodes: Some(Err("timed out".into())),
                ..checked()
            },
        ] {
            assert_eq!(title(&unclear), " Analysis ? ");
            assert!(draw(&unclear, Lang::En).contains("not everything could be read"));
        }
    }

    #[test]
    fn without_an_answer_it_claims_nothing() {
        let outdated = Analysis {
            is_outdated: true,
            ..checked()
        };
        assert_eq!(tab_title(&outdated).to_string(), " Analysis … ");
        let screen = draw(&outdated, Lang::En);
        assert!(screen.contains("Flink does not answer. Before that: 0 problems"));
        assert!(!screen.contains("No problem found"));
    }

    #[test]
    fn nodes_that_could_not_be_read_do_not_sound_like_unread_jobs() {
        let analysis = Analysis {
            nodes: Some(Err("timed out".into())),
            ..checked()
        };
        assert_eq!(
            summary_line(&analysis, Lang::En),
            " 0 problems, 1 of 1 jobs checked, nodes could not be read"
        );
    }

    #[test]
    fn says_what_is_wrong_what_it_means_and_what_to_do() {
        let near_timeout = JobProblem::Found(Finding::CheckpointsBackToBack {
            average_ms: 9_000,
            interval_ms: 10_000,
        });
        let analysis = Analysis {
            items: vec![
                item("orders", JobProblem::FailedWithoutCause, None),
                item("billing", near_timeout, Some(Duration::from_millis(11_200))),
            ],
            ..checked()
        };
        assert_eq!(tab_title(&analysis).to_string(), " Analysis ●1… ");

        let screen = draw(&analysis, Lang::En);
        for expected in [
            "1 problem, 1 of 1 jobs checked, 2 nodes checked",
            "● orders The job failed, and the reason is not known",
            "○ billing Checking for 12s more: It is saving its recovery point",
            "Effect It has stopped",
            "Do first The job failed, but Flink kept no exception",
        ] {
            assert!(screen.contains(expected), "{expected}: {screen}");
        }
        let screen = draw(&analysis, Lang::Ko);
        assert!(
            screen.replace(' ', "").contains("영향멈췄습니다."),
            "{screen}"
        );
    }

    #[test]
    fn a_node_says_whose_jobs_are_at_stake() {
        let full = |node| {
            let problem = NodeProblem::HeapFull {
                used: 95,
                max: 100,
                gc_ratio: None,
                idle_managed: None,
            };
            let item = Item {
                origin: Origin::Node(NodeFinding { node, problem }),
                severity: Severity::Warning,
                wait: None,
            };
            plain(&item, Lang::En).impact
        };
        assert!(full(Node::JobManager).contains("stops every job"));
        assert!(full(Node::TaskManager("tm-1".into())).contains("the jobs on it restart"));
    }
}
