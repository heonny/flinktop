use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::{Constraint, Flex, Layout, Rect};
use ratatui::style::{Color, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Clear, Paragraph, Widget, Wrap};

use crate::actions::confirm::{Change, Dialog, Stage, changes};
use crate::actions::desk::{Report, one_line};
use crate::actions::{Action, Checkpoint, Facts, Progress, Target};

use super::{MUTED, ellipsize, format_duration, state_style};

const WIDTH: u16 = 76;

/// The report and the rows it takes: the end of a savepoint's path tells it from others. A
/// long cause is cut, since the summary at the end has all of it. `job` is the one on screen,
/// `None` when it cannot be read.
pub fn report(report: &Report, job: Option<&Target>, width: u16) -> (Paragraph<'static>, u16) {
    const MOST_ROWS: u16 = 4;
    let paragraph = Paragraph::new(report_line(report, job)).wrap(Wrap { trim: false });
    let rows = wrapped_rows(&paragraph, width).unwrap_or(MOST_ROWS);
    (paragraph, rows.min(MOST_ROWS))
}

fn report_line(report: &Report, job: Option<&Target>) -> Line<'static> {
    let color = match &report.progress {
        Progress::Succeeded(_) => Color::Green,
        Progress::Failed { .. } | Progress::Rejected { .. } => Color::Red,
        Progress::Sending
        | Progress::Running
        | Progress::Unknown(_)
        | Progress::Waiting(_)
        | Progress::Saved { .. } => Color::Yellow,
    };
    let sent_to = &report.target;
    let when = match job {
        // In application mode, another job can have the same id.
        Some(job) if job.name != sent_to.name => {
            let name = crate::api::printable(&one_line(&sent_to.name));
            format!("Sent to {name}, which had the same id: ")
        }
        Some(job) if job.start_time != sent_to.start_time => {
            "Sent before this job was started again: ".to_owned()
        }
        _ => String::new(),
    };
    Line::styled(
        format!(" {when}{}", report.summary()),
        Style::new().fg(color),
    )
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
                let again = if dialog.is_sent_before(*action) {
                    " again, as the first may be lost"
                } else {
                    ""
                };
                let label = format!(" {}{again} ", action.title());
                lines.push(if *action == dialog.action() {
                    label.reversed().into()
                } else {
                    label.into()
                });
            }
            lines.push(Line::default());
            if dialog.choices() == [Action::Cancel] {
                let text = "Until the action before is over, the job takes no other.";
                lines.push(text.yellow().into());
            }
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
        Stage::Editing {
            facts,
            typed,
            selected,
            note,
        } => {
            lines.push(facts.target.name.clone().bold().into());
            lines.push(Line::default());
            lines.extend(vertex_rows(facts, typed, *selected));
            lines.push(Line::default());
            if let Some(note) = note {
                lines.push(note.clone().yellow().bold().into());
            }
            let keys = "j/k move  0-9 new parallelism  enter go on. It asks before it sends.";
            lines.push(keys.fg(MUTED).into());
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

const UNKNOWN_SAVEPOINT: &str = "Whether a savepoint is being taken now is unknown.";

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
        Action::Rescale => lines.extend(what_a_rescale_does(dialog, facts)),
        Action::Cancel => lines.extend(what_a_cancel_loses(dialog, facts)),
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
                lines.push(LOCAL_DISK.yellow().into());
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
                if dialog.action() == Action::Rescale {
                    lines.push("A restart of the job may make it fail.".yellow().into());
                }
            } else if snapshots.has_unlisted {
                lines.push(UNKNOWN_SAVEPOINT.into());
            }
            if matches!(dialog.action(), Action::Stop | Action::Cancel)
                && let Some(path) = &snapshots.restored_from
            {
                let text = format!(
                    "It was restored from {path}. If it was started to claim that, Flink deletes \
                     it."
                );
                lines.push(text.yellow().into());
            }
        }
        Err(_) => lines.push(UNKNOWN_SAVEPOINT.into()),
    }
    let is_savepoint = matches!(dialog.action(), Action::Savepoint | Action::Stop);
    if dialog.is_rescaling() && is_savepoint {
        let text = "A rescale of this job is not over. The restart it brings may make this fail.";
        lines.push(text.yellow().into());
    }
    if dialog.is_second() {
        let text = "A savepoint of this job may not be finished. Canceling now loses it.";
        lines.push(text.red().bold().into());
    }
    if dialog.is_resend() {
        lines.push(
            match dialog.action() {
                Action::Cancel => "Sent before, and what became of it is unknown.",
                _ => {
                    "Sent before without an answer, maybe received. Flink does not run the same \
                     id twice while it remembers it, which is not certain after the JobManager \
                     restarted."
                }
            }
            .yellow()
            .into(),
        );
    }
    if dialog.action().has_id() {
        let id = format!("trigger id {}", dialog.trigger_id());
        lines.push(id.fg(MUTED).into());
    }
    lines.push(Line::default());
    lines
}

/// At most as many rows as leave room for the rest in a terminal of 24 rows.
fn vertex_rows(facts: &Facts, typed: &[String], selected: usize) -> Vec<Line<'static>> {
    const MOST_ROWS: usize = 12;
    let vertices: Vec<_> = facts.vertices.iter().flatten().flatten().collect();
    let first = (selected + 1).saturating_sub(MOST_ROWS);
    let rows = vertices.iter().zip(typed).enumerate();
    let mut lines: Vec<Line> = rows
        .skip(first)
        .take(MOST_ROWS)
        .map(|(at, (vertex, typed))| {
            let name = ellipsize(Span::raw(vertex.name.as_str()), NAME_WIDTH);
            let (now, most) = (vertex.parallelism, vertex.bounds.upper_bound);
            let new = if at == selected {
                format!("{typed}_")
            } else {
                typed.clone()
            };
            let row = format!(" #{} {name}  now {now}, at most {most}  new: ", at + 1);
            let row = if at == selected {
                row.reversed()
            } else {
                row.into()
            };
            Line::from(vec![row, new.bold()])
        })
        .collect();
    if vertices.len() > MOST_ROWS {
        let text = format!(" vertex {} of {}", selected + 1, vertices.len());
        lines.push(text.fg(MUTED).into());
    }
    lines
}

const NAME_WIDTH: usize = 34;

fn what_a_rescale_does(dialog: &Dialog, facts: &Facts) -> Vec<Line<'static>> {
    let changes = changes(facts, dialog.wanted());
    let what = if changes.iter().all(Change::is_as_now) {
        "Only the most each vertex may use changes. The job runs with it already."
    } else {
        "The job starts again from its latest checkpoint, with another parallelism."
    };
    let mut lines: Vec<Line> = vec![what.yellow().bold().into()];
    lines.extend(changes.iter().map(|change| format!("  {change}").into()));
    let latest = facts
        .snapshots
        .as_ref()
        .map(|s| (s.latest_checkpoint.as_ref(), s.restored_from.as_ref()));
    lines.push(match latest {
        Ok((Some(latest), _)) => {
            let age = age(latest);
            format!(
                "The latest, {}, was {age}. What came after it is done again.",
                latest.id
            )
            .into()
        }
        Ok((None, Some(_))) => {
            "It has completed no checkpoint since it was restored, so what it did since may be \
             lost."
                .red()
                .bold()
                .into()
        }
        Ok((None, None)) => "It has no completed checkpoint yet. Without one, its state is lost."
            .red()
            .bold()
            .into(),
        Err(_) => {
            "Whether it has a completed checkpoint is unknown. Without one, its state is lost."
                .yellow()
                .into()
        }
    });
    lines.push("Output that is not exactly-once may then appear twice.".into());
    let text = "Flink may wait for the next checkpoint first. With too few slots, it settles for \
                fewer than asked.";
    lines.push(text.into());
    lines
}

fn age(checkpoint: &Checkpoint) -> String {
    checkpoint.age_ms.map_or_else(
        || "of unknown age".into(),
        |age| format!("{} old when this was read", format_duration(age)),
    )
}

fn what_a_cancel_loses(dialog: &Dialog, facts: &Facts) -> Vec<Line<'static>> {
    let mut lines: Vec<Line> = vec![
        "The job stops now, without a savepoint. Nothing starts it again by itself."
            .yellow()
            .bold()
            .into(),
        "A cluster in application mode shuts down with it.".into(),
    ];
    if facts.job_type != "STREAMING" {
        let text = "This is no streaming job: the work it has done so far is lost.";
        lines.push(text.yellow().into());
        return lines;
    }
    lines.extend(what_happens_to_the_checkpoints(facts));
    let offers_stop = dialog.choices().contains(&Action::Stop);
    if offers_stop && facts.refusal(Action::Stop).is_none() {
        lines.push("To keep its state as of now, use \"Stop with savepoint\" instead.".into());
    }
    lines
}

fn what_happens_to_the_checkpoints(facts: &Facts) -> Vec<Line<'static>> {
    let Ok(snapshots) = &facts.snapshots else {
        let text = "Whether it has a checkpoint, and whether that is deleted, is unknown.";
        return vec![text.yellow().into()];
    };
    let Some(latest) = &snapshots.latest_checkpoint else {
        let text = match snapshots.restored_from {
            None => "It has no completed checkpoint, so its state is lost.",
            Some(_) => {
                "It has completed no checkpoint since it was restored, so what it did since is \
                 lost."
            }
        };
        return vec![text.red().bold().into()];
    };
    let which = format!("The latest, {}, was {}.", latest.id, age(latest));
    let (path, becomes) = match (&latest.path, facts.keeps_checkpoints) {
        (None, _) => {
            let text = format!("Its checkpoints are only in the JobManager's memory. {which}");
            return vec![text.red().bold().into()];
        }
        (Some(_), Some(false)) => {
            let text = format!("Its checkpoints will be DELETED. {which}");
            return vec![text.red().bold().into()];
        }
        (Some(path), Some(true)) => (path, "Its checkpoints stay.".into()),
        (Some(path), None) => (
            path,
            "Whether its checkpoints are deleted is unknown.".yellow(),
        ),
    };
    let mut lines = vec![Line::from(vec![becomes, format!(" {which} {path}").into()])];
    if may_be_a_local_disk(path) {
        lines.push(LOCAL_DISK.yellow().into());
    }
    lines
}

const LOCAL_DISK: &str = "That may be a disk of one machine only. Unless all machines of the \
                          cluster share it, nothing can be restored from it.";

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
        for _ in 0..3 {
            dialog.handle_key(KeyCode::Down.into(), std::time::Instant::now());
        }
        let local = Facts {
            savepoint_dir: Ok(Some("file:///sp".into())),
            tolerable_failures: None,
            snapshots: Ok(Snapshots {
                running_savepoints: 1,
                has_unlisted: false,
                restored_from: Some("file:///sp/0".into()),
                latest_checkpoint: None,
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
    fn a_savepoint_question_tells_of_a_rescale_that_is_not_over() {
        for (downs, is_told) in [(0, false), (1, true), (3, true)] {
            let mut dialog =
                Dialog::new(facts().target, String::new(), None).with_rescale_open(true);
            for _ in 0..downs {
                dialog.handle_key(KeyCode::Down.into(), std::time::Instant::now());
            }
            let screen = draw_question(80, 24, dialog, facts()).1;
            assert_eq!(
                screen.contains("A rescale of this job is not over"),
                is_told
            );
        }
    }

    #[test]
    fn a_rescale_shows_the_vertices_and_then_what_it_does() {
        let now = std::time::Instant::now();
        let draw = |dialog: &Dialog| {
            let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
            let mut fits = false;
            terminal
                .draw(|frame| fits = render(frame, frame.area(), dialog, "http://flink:8081"))
                .unwrap();
            let screen = terminal.backend().to_string();
            assert!(fits, "{screen}");
            screen
        };
        let ask = |facts: Facts| {
            let mut dialog = Dialog::new(facts.target.clone(), "abc123".into(), None);
            for key in [KeyCode::Down, KeyCode::Down, KeyCode::Enter] {
                dialog.handle_key(key.into(), now);
            }
            dialog.apply(Ok(facts));
            dialog.handle_key(KeyCode::Char('3').into(), now);
            let edit = draw(&dialog);
            dialog.handle_key(KeyCode::Enter.into(), now);
            (edit, draw(&dialog))
        };
        let mut facts = crate::actions::tests::rescalable();
        facts.snapshots.as_mut().unwrap().running_savepoints = 1;
        let (edit, screen) = ask(facts.clone());
        assert!(
            edit.contains("#1 Source  now 2, at most 2  new: 3_"),
            "{edit}"
        );
        assert!(edit.contains("#2 Sink  now 1, at most 1"), "{edit}");
        for part in [
            "starts again from its latest checkpoint",
            "#1 Source, now 2, new 3",
            "no completed checkpoint yet",
            "may then appear twice",
            "too few slots",
            "already being taken",
            "may make it fail",
            "Type 3f9a1c",
        ] {
            assert!(screen.contains(part), "{part}\n{screen}");
        }
        assert!(!screen.contains("Sink") && !screen.contains("trigger id"));

        facts.snapshots.as_mut().unwrap().latest_checkpoint = Some(Checkpoint {
            id: 41,
            age_ms: Some(32_000),
            path: None,
        });
        assert!(ask(facts.clone()).1.contains("The latest, 41, was 32s old"));
        let mut restored = facts.clone();
        let snapshots = restored.snapshots.as_mut().unwrap();
        snapshots.latest_checkpoint = None;
        snapshots.restored_from = Some("s3://sp/0".into());
        assert!(ask(restored).1.contains("since it was restored"));
        let mut lacking = facts.clone();
        let vertices = lacking.vertices.as_mut().unwrap().as_mut().unwrap();
        vertices[0].parallelism = 3;
        vertices[0].bounds.upper_bound = 9;
        assert!(ask(lacking).1.contains("runs with it already"));

        let mut alike = facts.clone();
        for (at, vertex) in alike
            .vertices
            .as_mut()
            .unwrap()
            .as_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            vertex.name = format!("Window(TumblingEventTimeWindows(60000)) -> Sink: orders-{at}");
        }
        assert!(
            ask(alike).1.contains("orders-0"),
            "the end of the name tells it"
        );

        let mut dialog = Dialog::new(facts.target.clone(), String::new(), None);
        for key in [KeyCode::Down, KeyCode::Down, KeyCode::Enter] {
            dialog.handle_key(key.into(), now);
        }
        dialog.apply(Ok(facts.clone()));
        dialog.handle_key(KeyCode::Enter.into(), now);
        assert!(draw(&dialog).contains("No vertex gets another parallelism"));

        facts.snapshots = Err("503".into());
        assert!(
            ask(facts.clone())
                .1
                .contains("completed checkpoint is unknown")
        );

        let vertices = facts.vertices.as_mut().unwrap().as_mut().unwrap();
        *vertices = (0..30)
            .map(|at| crate::actions::Vertex {
                name: format!("V{at}"),
                ..vertices[0].clone()
            })
            .collect();
        let mut dialog = Dialog::new(facts.target.clone(), String::new(), None);
        for key in [KeyCode::Down, KeyCode::Down, KeyCode::Enter] {
            dialog.handle_key(key.into(), now);
        }
        dialog.apply(Ok(facts));
        for _ in 0..40 {
            dialog.handle_key(KeyCode::Down.into(), now);
        }
        let screen = draw(&dialog);
        assert!(
            screen.contains("V29") && screen.contains("vertex 30 of 30"),
            "{screen}"
        );
    }

    #[test]
    fn the_cancel_question_says_what_becomes_of_the_checkpoints() {
        let ask = |facts: Facts| {
            let mut dialog = Dialog::new(facts.target.clone(), "abc123".into(), None);
            for _ in 0..4 {
                dialog.handle_key(KeyCode::Down.into(), std::time::Instant::now());
            }
            let (fits, screen) = draw_question(80, 24, dialog, facts);
            assert!(fits, "{screen}");
            assert!(screen.contains("without a savepoint"), "{screen}");
            assert!(screen.contains("Type 3f9a1c"), "{screen}");
            assert!(!screen.contains("trigger id"), "{screen}");
            screen
        };
        let with = |path: Option<&str>, keeps_checkpoints| Facts {
            snapshots: Ok(Snapshots {
                running_savepoints: 0,
                has_unlisted: false,
                restored_from: Some("s3://sp/0".into()),
                latest_checkpoint: Some(Checkpoint {
                    id: 41,
                    age_ms: Some(32_000),
                    path: path.map(Into::into),
                }),
            }),
            keeps_checkpoints,
            ..facts()
        };
        let path = Some("s3://cp/chk-41");
        for (facts, part) in [
            (
                with(path, Some(false)),
                "will be DELETED. The latest, 41, was 32s old",
            ),
            (
                with(path, Some(true)),
                "stay. The latest, 41, was 32s old when this was read. s3://cp/chk-41",
            ),
            (with(path, None), "are deleted is unknown"),
            (with(None, Some(true)), "only in the JobManager's memory"),
        ] {
            let screen = ask(facts).replace(['\n', '"', '│'], "");
            let screen = screen.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(screen.contains(part), "{part}\n{screen}");
            assert!(screen.contains("restored from s3://sp/0"), "{screen}");
            assert!(screen.contains("Stop with savepoint"), "{screen}");
        }
        assert!(ask(facts()).contains("its state is lost"));
        let mut ageless = with(path, Some(false));
        let snapshots = ageless.snapshots.as_mut().unwrap();
        snapshots.latest_checkpoint.as_mut().unwrap().age_ms = None;
        assert!(ask(ageless).contains("of unknown age"));
        let mut restored = facts();
        restored.snapshots.as_mut().unwrap().restored_from = Some("s3://sp/0".into());
        restored.snapshots.as_mut().unwrap().running_savepoints = 1;
        let screen = ask(restored);
        assert!(screen.contains("since it was restored"), "{screen}");
        assert!(screen.contains("already being taken"), "{screen}");
        for keeps in [Some(true), None] {
            assert!(ask(with(Some("file:/cp/chk-41"), keeps)).contains("disk of one machine"));
            assert!(!ask(with(path, keeps)).contains("disk of one machine"));
        }
        let failing = Facts {
            state: "RESTARTING".into(),
            ..facts()
        };
        assert!(!ask(failing).contains("Stop with"), "it cannot be stopped");
        let mut dialog = Dialog::only_cancel(facts().target, String::new());
        dialog = dialog.with_savepoint_running(true);
        let now = std::time::Instant::now();
        dialog.handle_key(KeyCode::Enter.into(), now);
        dialog.apply(Ok(facts()));
        dialog.drawn(true, now);
        let later = now + std::time::Duration::from_secs(1);
        for ch in "3f9a1c".chars() {
            dialog.handle_key(KeyCode::Char(ch).into(), later);
        }
        dialog.handle_key(KeyCode::Enter.into(), later);
        let (_, screen) = draw_question(80, 24, dialog, facts());
        assert!(screen.contains("Canceling now loses it"), "{screen}");
        assert!(screen.contains("Type lose it"), "{screen}");
        assert!(!screen.contains("Stop with"), "it is not offered here");
        let again = Dialog::only_cancel(facts().target, String::new()).with_cancel_sent(true);
        let screen = draw_question(80, 24, again, facts()).1;
        assert!(screen.contains("what became of it") && !screen.contains("same id"));
        let unread = Facts {
            snapshots: Err("503".into()),
            ..facts()
        };
        assert!(ask(unread).contains("is deleted, is unknown"));
        let batch = Facts {
            job_type: "BATCH".into(),
            ..facts()
        };
        let screen = ask(batch);
        assert!(screen.contains("work it has done") && !screen.contains("Stop with"));
    }

    #[test]
    fn the_question_tells_of_a_savepoint_that_is_already_being_taken() {
        let ask = |running: Result<usize, String>| {
            let snapshots = running.map(|running_savepoints| Snapshots {
                running_savepoints,
                has_unlisted: false,
                restored_from: Some("s3://sp/0".into()),
                latest_checkpoint: None,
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
        let (paragraph, rows) = report(&Report::for_test(Progress::Succeeded(place)), None, 80);
        let mut terminal = Terminal::new(TestBackend::new(80, rows)).unwrap();
        terminal
            .draw(|frame| frame.render_widget(paragraph, frame.area()))
            .unwrap();
        let shown = terminal.backend().to_string().replace(['"', '\n'], "");
        assert!(shown.contains("0123456789ab"), "{shown}");

        let endless = Progress::Unknown("why ".repeat(500));
        assert_eq!(report(&Report::for_test(endless), None, 80).1, 4);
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
        assert!(again.contains("Cancel without savepoint"));
        assert_eq!(again.matches("again").count(), 1, "{again}");
    }

    #[test]
    fn an_unknown_outcome_does_not_look_like_a_failure() {
        let unknown = report_line(&Report::for_test(Progress::Unknown(String::new())), None);
        let failure = Progress::Failed {
            cause: String::new(),
            job_state: String::new(),
        };
        let failed = report_line(&Report::for_test(failure), None);
        assert_eq!(unknown.style.fg, Some(Color::Yellow));
        assert_eq!(failed.style.fg, Some(Color::Red));
    }

    #[test]
    fn a_report_outlives_a_restart_of_the_job_and_says_so() {
        let sent = Report::for_test(Progress::Unknown("gone".into()));
        let mut restarted = sent.target.clone();
        restarted.start_time += 1;
        let text = |job| report_line(&sent, job).to_string();

        assert!(text(Some(&restarted)).starts_with(" Sent before this job was started again: "));
        let mut other = restarted.clone();
        other.name = "payments".into();
        let expected = format!(" Sent to {}, which had the same id: ", sent.target.name);
        assert!(text(Some(&other)).starts_with(&expected));
        assert!(text(Some(&sent.target)).starts_with(" checkpoint unknown"));
        assert!(
            text(None).starts_with(" checkpoint unknown"),
            "the job is gone"
        );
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
