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

pub fn report_line(report: &Report) -> Line<'static> {
    let color = match &report.progress {
        Progress::Succeeded(_) => Color::Green,
        Progress::Failed { .. } | Progress::Rejected { .. } => Color::Red,
        Progress::Sending | Progress::Running | Progress::Unknown(_) => Color::Yellow,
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
            Stage::Menu => " Actions ",
            _ => match dialog.action() {
                Action::Checkpoint => " Trigger a checkpoint ",
            },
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
            let label = if dialog.is_resend() {
                format!(
                    "{} again, as the first may be lost",
                    dialog.action().title()
                )
            } else {
                dialog.action().title().to_owned()
            };
            lines.push(format!(" {label} ").reversed().into());
            lines.push(Line::default());
            lines.push("enter choose. It asks before it sends.".fg(MUTED).into());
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

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::crossterm::event::KeyCode;

    use super::*;

    fn draw(width: u16, height: u16, is_resend: bool, facts: Facts) -> (bool, String) {
        let mut dialog = Dialog::new(facts.target.clone(), "abc123".into(), is_resend);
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
