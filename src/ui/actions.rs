use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Constraint, Flex, Layout, Rect};
use ratatui::style::{Color, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Widget, Wrap};

use crate::actions::confirm::{Dialog, Stage};
use crate::actions::desk::Report;
use crate::actions::{Action, Facts, Progress};

use super::{MUTED, state_style};

const WIDTH: u16 = 76;

/// The report and the rows it takes: the end of a savepoint's path tells it from others. A
/// long cause is cut, since the summary at the end has all of it.
pub fn report(report: &Report, width: u16) -> (Paragraph<'static>, u16) {
    const MOST_ROWS: u16 = 4;
    let paragraph = Paragraph::new(report_line(report)).wrap(Wrap { trim: false });
    let rows = wrapped_rows(&paragraph, width).unwrap_or(MOST_ROWS);
    (paragraph, rows.min(MOST_ROWS))
}

fn report_line(report: &Report) -> Line<'static> {
    let color = match &report.progress {
        Progress::Succeeded(_) => Color::Green,
        Progress::Failed { .. } | Progress::Rejected { .. } => Color::Red,
        Progress::Sending | Progress::Running | Progress::Unknown(_) | Progress::Saved { .. } => {
            Color::Yellow
        }
    };
    Line::styled(format!(" {}", report.summary()), Style::new().fg(color))
}

/// Returns whether all of the dialog fit the area. If not, it shows only that: a question
/// must not be answered with its warnings out of sight.
pub fn render(frame: &mut Frame, area: Rect, dialog: &Dialog, url: &str) -> bool {
    let [area] = Layout::horizontal([Constraint::Max(WIDTH)])
        .flex(Flex::Center)
        .areas(area);
    let mut paragraph = Paragraph::new(lines(dialog, url)).wrap(Wrap { trim: false });
    let mut rows = wrapped_rows(&paragraph, area.width.saturating_sub(2));
    let fits = rows.is_some_and(|rows| rows + 2 <= area.height);
    if !fits {
        let text = "The terminal is too small to show this action. Enlarge it to go on.";
        paragraph = Paragraph::new(text.yellow()).wrap(Wrap { trim: false });
        rows = Some(area.height.saturating_sub(2));
    }
    let [area] = Layout::vertical([Constraint::Max(rows.unwrap_or(0) + 2)])
        .flex(Flex::Center)
        .areas(area);
    let block = Block::bordered()
        .title(match dialog.stage() {
            Stage::Menu => " Actions ".to_owned(),
            _ => format!(" {} ", dialog.action().title()),
        })
        .title_bottom(" esc close, nothing is sent ")
        .border_style(Style::new().fg(Color::Yellow));
    frame.render_widget(Clear, area);
    frame.render_widget(paragraph.block(block), area);
    fits
}

/// How many rows the text takes, whose last line must not be blank. `None` when it is more
/// than any screen has. ratatui's own count is not stable API yet.
fn wrapped_rows(paragraph: &Paragraph, width: u16) -> Option<u16> {
    const MOST: u16 = 200;
    let area = Rect::new(0, 0, width, MOST);
    let mut buffer = Buffer::empty(area);
    paragraph.render(area, &mut buffer);
    let is_blank = |y: u16| (0..width).all(|x| buffer[(x, y)].symbol() == " ");
    let last = (0..MOST).rev().find(|y| !is_blank(*y))?;
    (last + 1 < MOST).then_some(last + 1)
}

fn lines(dialog: &Dialog, url: &str) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(url.to_owned())];
    match dialog.stage() {
        Stage::Menu => {
            lines.push(dialog.target().name.clone().bold().into());
            lines.push(Line::default());
            for action in dialog.choices() {
                let again = if dialog.is_resend() {
                    " again, as the first may be lost"
                } else {
                    ""
                };
                let label = format!(" {}{again} ", action.title());
                lines.push(if action == dialog.action() {
                    label.reversed().into()
                } else {
                    label.into()
                });
            }
            lines.push(Line::default());
            let keys = "j/k move  enter choose. It asks before it sends.";
            lines.push(keys.fg(MUTED).into());
        }
        Stage::Loading => {
            lines.push(dialog.target().name.clone().bold().into());
            lines.push("Reading the job...".into());
        }
        Stage::Refused(reason) => {
            lines.push(dialog.target().name.clone().bold().into());
            lines.push(Line::default());
            lines.push(reason.clone().yellow().into());
            lines.push("Nothing was sent.".into());
        }
        Stage::Asking {
            facts, input, note, ..
        } => {
            lines.extend(question(dialog, facts));
            if let Some(note) = note {
                lines.push(note.yellow().bold().into());
            }
            lines.push(Line::from(vec![
                format!("Type {} and enter to send: ", dialog.password()).into(),
                input.clone().bold(),
                "_".into(),
            ]));
        }
        Stage::Checking(facts) => {
            lines.extend(question(dialog, facts));
            lines.push("Checking the job once more...".into());
        }
    }
    lines
}

fn question(dialog: &Dialog, facts: &Facts) -> Vec<Line<'static>> {
    let cluster = match &facts.cluster_id {
        Ok(Some(id)) => format!("cluster {id}"),
        Ok(None) => "no cluster id is set".into(),
        Err(_) => "cluster id unknown, could not be read".into(),
    };
    let mut lines = vec![
        cluster.fg(MUTED).into(),
        Line::from(vec![
            facts.target.name.clone().bold(),
            "  ".into(),
            Span::styled(facts.state.clone(), state_style(&facts.state)),
        ]),
        format!("job id {}", facts.target.jid).fg(MUTED).into(),
        Line::default(),
    ];
    match dialog.action() {
        Action::Checkpoint => {
            lines.push("The job keeps running and takes one checkpoint now.".into());
            // The interval's own checkpoints fail the job by the same setting.
            lines.push(match facts.tolerable_failures {
                Some(0) => "This job tolerates no failed checkpoint: if this one fails, the job \
                            may restart."
                    .yellow()
                    .into(),
                Some(n) if n > 0 => {
                    format!("This job tolerates {n} failed checkpoints in a row.").into()
                }
                _ => "How many failed checkpoints this job tolerates is unknown.".into(),
            });
        }
        Action::Savepoint | Action::Stop => {
            if dialog.action() == Action::Stop {
                let text = "The job takes a savepoint and then stops. Nothing starts it again by \
                            itself.";
                lines.push(text.yellow().bold().into());
                let text = "A cluster in application mode shuts down with it.";
                lines.push(text.into());
            } else {
                lines.push("The job keeps running and takes one savepoint now.".into());
            }
            let dir = facts.savepoint_dir.as_ref().ok().and_then(Option::as_deref);
            let dir = dir.unwrap_or("unknown");
            lines.push(format!("It is written to {dir}, in the canonical format.").into());
            lines.push(
                "Flink keeps it, unless a job is later restored from it and claims it.".into(),
            );
            if may_be_a_local_disk(dir) {
                let text = "That may be a disk of one machine only. Unless all machines of the \
                            cluster share it, the savepoint cannot be restored.";
                lines.push(text.yellow().into());
            }
            // Flink 2.0 and 2.1 restarted a job over it. Without checkpoints a job does not restart
            // unless it is configured to.
            lines.push("If it fails, the job may restart or fail.".yellow().into());
            if facts.tolerable_failures.is_none() {
                let text = "This job takes no checkpoints, so its state may then be lost.";
                lines.push(text.yellow().into());
            }
        }
    }
    match &facts.snapshots {
        Ok(snapshots) => {
            if snapshots.running_savepoints > 0 {
                let text = "A savepoint of this job is already being taken, maybe by someone else.";
                lines.push(text.yellow().into());
            }
            if dialog.action() == Action::Stop
                && let Some(path) = &snapshots.restored_from
            {
                let text = format!(
                    "It was restored from {path}. If it was started to claim that, Flink deletes \
                     it."
                );
                lines.push(text.yellow().into());
            }
        }
        Err(_) => lines.push("Whether a savepoint is being taken now is unknown.".into()),
    }
    if dialog.is_resend() {
        lines.push(
            "Sent before without an answer, maybe received. Flink does not run the same id \
             twice while it remembers it, which is not certain after the JobManager restarted."
                .yellow()
                .into(),
        );
    }
    lines.push(
        format!("trigger id {}", dialog.trigger_id())
            .fg(MUTED)
            .into(),
    );
    lines.push(Line::default());
    lines
}

/// A path without a scheme is on the default file system, which is the local one unless
/// `fs.default-scheme` says otherwise.
fn may_be_a_local_disk(dir: &str) -> bool {
    dir.split_once("://")
        .is_none_or(|(scheme, _)| scheme.trim().eq_ignore_ascii_case("file"))
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::crossterm::event::KeyCode;

    use super::*;
    use crate::actions::Snapshots;

    fn draw(width: u16, height: u16, is_resend: bool, facts: Facts) -> (bool, String) {
        let resend = is_resend.then_some(Action::Checkpoint);
        let dialog = Dialog::new(facts.target.clone(), "abc123".into(), resend);
        draw_question(width, height, dialog, facts)
    }

    fn draw_question(width: u16, height: u16, mut dialog: Dialog, facts: Facts) -> (bool, String) {
        dialog.handle_key(KeyCode::Enter.into(), std::time::Instant::now());
        dialog.apply(Ok(facts));
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        let mut fits = false;
        terminal
            .draw(|frame| fits = render(frame, frame.area(), &dialog, "http://flink:8081"))
            .unwrap();
        (fits, terminal.backend().to_string())
    }

    fn facts() -> Facts {
        Facts {
            cluster_id: Ok(Some("prod".into())),
            ..crate::actions::tests::facts()
        }
    }

    #[test]
    fn the_question_names_the_target_and_what_can_go_wrong() {
        let (fits, screen) = draw(80, 20, false, facts());
        assert!(fits);
        for part in [
            "http://flink:8081",
            "cluster prod",
            "orders",
            "RUNNING",
            crate::actions::tests::JID,
            "tolerates no failed checkpoint",
            "trigger id abc123",
            "Type yes",
        ] {
            assert!(screen.contains(part), "{part}\n{screen}");
        }
        let unread = Facts {
            cluster_id: Err("503".into()),
            ..facts()
        };
        assert!(draw(80, 20, false, unread).1.contains("cluster id unknown"));
        assert!(draw(80, 20, true, facts()).1.contains("maybe received"));
        let tolerant = Facts {
            tolerable_failures: Some(3),
            ..facts()
        };
        let screen = draw(80, 20, false, tolerant).1;
        assert!(
            screen.contains("tolerates 3 failed checkpoints"),
            "{screen}"
        );
    }

    #[test]
    fn the_savepoint_question_says_where_it_goes_and_what_can_go_wrong() {
        let ask = |facts: Facts| {
            let mut dialog = Dialog::new(facts.target.clone(), "abc123".into(), None);
            dialog.handle_key(KeyCode::Down.into(), std::time::Instant::now());
            let (fits, screen) = draw_question(80, 21, dialog, facts);
            assert!(fits, "{screen}");
            screen
        };
        let screen = ask(facts());
        for part in [
            "Take a savepoint",
            "written to s3://sp",
            "the job may restart or fail",
            "Type yes",
        ] {
            assert!(screen.contains(part), "{part}\n{screen}");
        }
        assert!(!screen.contains("disk of one machine") && !screen.contains("may then be lost"));

        for dir in ["file:///sp", "file:/sp", "FILE:///sp", "/sp"] {
            let screen = ask(Facts {
                savepoint_dir: Ok(Some(dir.into())),
                tolerable_failures: None,
                ..facts()
            });
            assert!(screen.contains("disk of one machine"), "{dir}\n{screen}");
            assert!(screen.contains("state may then be lost"), "{screen}");
        }
    }

    #[test]
    fn the_stop_question_says_that_the_job_ends_and_what_to_type() {
        let mut dialog = Dialog::new(facts().target, "abc123".into(), None);
        for _ in 0..2 {
            dialog.handle_key(KeyCode::Down.into(), std::time::Instant::now());
        }
        let local = Facts {
            savepoint_dir: Ok(Some("file:///sp".into())),
            tolerable_failures: None,
            snapshots: Ok(Snapshots {
                running_savepoints: 1,
                restored_from: Some("file:///sp/0".into()),
            }),
            ..facts()
        };
        let (fits, screen) = draw_question(80, 24, dialog, local);
        assert!(fits, "{screen}");
        for part in [
            "Stop with savepoint",
            "then stops",
            "application mode shuts down",
            "written to file:///sp",
            "disk of one machine",
            "may restart or fail",
            "already being taken",
            "restored from file:///sp/0",
            "Type 3f9a1c",
        ] {
            assert!(screen.contains(part), "{part}\n{screen}");
        }
        assert!(!screen.contains("keeps running"));
    }

    #[test]
    fn the_question_tells_of_a_savepoint_that_is_already_being_taken() {
        let ask = |running: Result<usize, String>| {
            let snapshots = running.map(|running_savepoints| Snapshots {
                running_savepoints,
                restored_from: Some("s3://sp/0".into()),
            });
            let facts = Facts {
                snapshots,
                ..facts()
            };
            draw(80, 20, false, facts).1
        };
        let screen = ask(Ok(0));
        assert!(!screen.contains("being taken") && !screen.contains("restored from"));
        assert!(ask(Ok(1)).contains("already being taken"));
        assert!(ask(Err("503".into())).contains("being taken now is unknown"));
    }

    #[test]
    fn a_long_place_of_a_savepoint_is_shown_to_its_end() {
        let place = format!("s3://{}/savepoint-3f9a1c-0123456789ab", "a".repeat(70));
        let (paragraph, rows) = report(&Report::for_test(Progress::Succeeded(place)), 80);
        let mut terminal = Terminal::new(TestBackend::new(80, rows)).unwrap();
        terminal
            .draw(|frame| frame.render_widget(paragraph, frame.area()))
            .unwrap();
        let shown = terminal.backend().to_string().replace(['"', '\n'], "");
        assert!(shown.contains("0123456789ab"), "{shown}");

        let endless = Progress::Unknown("why ".repeat(500));
        assert_eq!(report(&Report::for_test(endless), 80).1, 4);
    }

    #[test]
    fn the_menu_shows_every_action_and_only_one_to_send_again() {
        let menu = |resend| {
            let dialog = Dialog::new(facts().target, "abc123".into(), resend);
            let mut terminal = Terminal::new(TestBackend::new(80, 20)).unwrap();
            terminal
                .draw(|frame| {
                    render(frame, frame.area(), &dialog, "http://flink:8081");
                })
                .unwrap();
            terminal.backend().to_string()
        };
        let all = menu(None);
        assert!(all.contains("Trigger a checkpoint") && all.contains("Take a savepoint"));
        let again = menu(Some(Action::Savepoint));
        assert!(again.contains("Take a savepoint again"));
        assert!(!again.contains("Trigger a checkpoint"));
    }

    #[test]
    fn an_unknown_outcome_does_not_look_like_a_failure() {
        let unknown = report_line(&Report::for_test(Progress::Unknown(String::new())));
        let failed = report_line(&Report::for_test(Progress::Failed {
            cause: String::new(),
            job_state: String::new(),
        }));
        assert_eq!(unknown.style.fg, Some(Color::Yellow));
        assert_eq!(failed.style.fg, Some(Color::Red));
    }

    #[test]
    fn a_question_that_does_not_fit_is_not_shown_in_part() {
        let mut long = facts();
        long.target.name = "a long name of a job ".repeat(30);
        for (width, height, facts) in [(80, 10, facts()), (12, 24, facts()), (80, 16, long)] {
            let (fits, screen) = draw(width, height, false, facts);
            assert!(!fits, "{screen}");
            assert!(!screen.contains("Type yes"), "{screen}");
        }
    }
}
