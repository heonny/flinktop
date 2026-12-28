use ratatui::Frame;
use ratatui::layout::{Constraint, Flex, Layout, Rect};
use ratatui::style::{Color, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};

use super::MUTED;
use crate::App;

/// FLINKTOP, letter by letter. Full blocks, since an outline of slashes and underscores is
/// hard to read.
const NAME: [[&str; 5]; 8] = [
    ["█████", "██   ", "████ ", "██   ", "██   "],
    ["██   ", "██   ", "██   ", "██   ", "█████"],
    ["██", "██", "██", "██", "██"],
    ["██   ██", "███  ██", "██ █ ██", "██  ███", "██   ██"],
    ["██  ██", "██ ██ ", "████  ", "██ ██ ", "██  ██"],
    ["██████", "  ██  ", "  ██  ", "  ██  ", "  ██  "],
    [" ████ ", "██  ██", "██  ██", "██  ██", " ████ "],
    ["█████ ", "██  ██", "█████ ", "██    ", "██    "],
];
const NAME_WIDTH: u16 = 57;
/// Orange. The F is what tells the name from any other top.
const ACCENT: Color = Color::Indexed(208);
const BAR_WIDTH: usize = 30;

/// Shown while the first checks run, and for as long as the JobManager does not answer.
pub fn render(frame: &mut Frame, area: Rect, app: &App) {
    let mut lines: Vec<Line> = Vec::new();
    let has_room = area.height >= 14 && area.width >= NAME_WIDTH;
    if has_room {
        lines.extend((0..5).map(name_row));
        lines.push(Line::default());
    } else {
        lines.push(vec!["F".fg(ACCENT).bold(), "LINKTOP".cyan().bold()].into());
    }
    lines.push(concat!("v", env!("CARGO_PKG_VERSION")).fg(MUTED).into());
    lines.push(Line::default());
    let (done, total) = app.start_progress();
    lines.push(bar(done, total).into());
    lines.push(match (&app.snapshot, &app.last_error) {
        (None, Some(_)) => "Could not reach the JobManager. Retrying...".red().into(),
        (None, None) => "Connecting...".into(),
        (Some(_), _) if app.node_check.is_none() => "Reading the nodes".into(),
        (Some(_), _) => {
            let analysis = &app.analysis;
            format!(
                "{} of {} jobs checked",
                analysis.jobs_checked, analysis.jobs
            )
            .into()
        }
    });
    lines.push(Line::default());
    match (&app.snapshot, &app.last_error) {
        (Some(_), _) => lines.push("any key to go on".fg(MUTED).into()),
        (None, Some(error)) => lines.push(error.as_str().fg(MUTED).into()),
        (None, None) => {}
    }

    let text = Paragraph::new(lines).centered().wrap(Wrap { trim: false });
    // An error can wrap to several rows.
    let height = if has_room { 14 } else { 8 };
    let [area] = Layout::vertical([Constraint::Length(height)])
        .flex(Flex::Center)
        .areas(area);
    frame.render_widget(text, area);
}

fn name_row<'a>(row: usize) -> Line<'a> {
    let mut spans: Vec<Span> = Vec::new();
    for (at, letter) in NAME.iter().enumerate() {
        if at > 0 {
            spans.push("  ".into());
        }
        let color = if at == 0 { ACCENT } else { Color::Cyan };
        spans.push(letter[row].fg(color));
    }
    Line::from(spans)
}

fn bar(done: usize, total: usize) -> String {
    let filled = (BAR_WIDTH * done).checked_div(total).unwrap_or(0);
    "█".repeat(filled) + &"░".repeat(BAR_WIDTH - filled)
}

#[cfg(test)]
mod tests {
    use super::{NAME_WIDTH, bar, name_row};

    #[test]
    fn every_row_of_the_name_is_as_wide_as_the_others() {
        for row in 0..5 {
            assert_eq!(name_row(row).width(), usize::from(NAME_WIDTH));
        }
    }

    #[test]
    fn the_bar_is_full_only_when_all_is_done() {
        assert_eq!(bar(0, 2), "░".repeat(30));
        assert_eq!(bar(16, 32), "█".repeat(15) + &"░".repeat(15));
        assert!(bar(31, 32).ends_with('░'));
        assert_eq!(bar(32, 32), "█".repeat(30));
    }
}
