//! Names with their values as scrolling text, for lists where a value must never be cut.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Stylize;
use ratatui::text::Line;
use ratatui::widgets::{Block, Paragraph};
use unicode_width::UnicodeWidthStr;

use super::{MUTED, clamp_scroll};
use super::{Scroll, exceptions::wrap_hard};

pub struct Group {
    pub heading: Option<&'static str>,
    pub fields: Vec<(String, String)>,
    /// Shown when there are no fields.
    pub empty: &'static str,
}

pub fn render(
    frame: &mut Frame,
    area: Rect,
    title: Line<'static>,
    groups: Vec<Group>,
    scroll: &mut Scroll,
) {
    let mut block = Block::bordered().title(title);
    let inner = block.inner(area);
    let lines = lines(groups, inner.width.into());
    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    if let Some(range) = clamp_scroll(scroll, rows, inner.height) {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
    let text = Paragraph::new(lines).scroll((scroll.top, 0));
    frame.render_widget(text.block(block), area);
}

/// Values line up after the longest name, unless that would leave them less than a quarter
/// of the width. A value that does not fit beside its name follows on lines of its own.
fn lines(groups: Vec<Group>, width: usize) -> Vec<Line<'static>> {
    const GAP: usize = 2;
    let names = groups.iter().flat_map(|group| &group.fields);
    let longest = names.map(|(name, _)| name.width()).max().unwrap_or(0);
    let value_start = longest.min(width * 3 / 4) + GAP;

    let mut lines: Vec<Line> = Vec::new();
    for group in groups {
        if !lines.is_empty() {
            lines.push(Line::default());
        }
        lines.extend(group.heading.map(|heading| Line::from(heading.bold())));
        if group.fields.is_empty() {
            lines.extend(wrap_hard(group.empty, width).into_iter().map(Line::from));
        }
        for (name, value) in group.fields {
            // The terminal gets no control characters, so a tab would join two words.
            let value = value.replace('\t', "    ");
            let is_one_line = !value.contains('\n');
            let fits = name.width() + GAP <= value_start && value_start + value.width() <= width;
            if is_one_line && fits {
                let padding = " ".repeat(value_start - name.width());
                lines.push(Line::from(vec![
                    name.fg(MUTED),
                    padding.into(),
                    value.into(),
                ]));
                continue;
            }
            let name_rows = wrap_hard(&name, width).into_iter();
            lines.extend(name_rows.map(|row| Line::from(row.fg(MUTED))));
            let value_rows = value
                .lines()
                .flat_map(|line| wrap_hard(line, width.saturating_sub(GAP)));
            lines.extend(value_rows.map(|row| Line::from(format!("  {row}"))));
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(fields: &[(&str, &str)], width: usize) -> Vec<String> {
        let group = Group {
            heading: None,
            fields: fields
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            empty: "None.",
        };
        lines(vec![group], width)
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn puts_a_value_that_does_not_fit_on_its_own_lines() {
        assert_eq!(
            text(&[("input", "orders"), ("id", "abcdefghijklmnopqrst")], 16),
            ["input  orders", "id", "  abcdefghijklmn", "  opqrst"]
        );
    }

    #[test]
    fn one_long_name_does_not_push_every_value_down() {
        assert_eq!(
            text(&[("a.very.long.name.of.a.parameter", "1"), ("id", "7")], 20),
            [
                "a.very.long.name.of.",
                "a.parameter",
                "  1",
                "id               7"
            ]
        );
    }

    #[test]
    fn keeps_line_breaks_and_tabs_apart() {
        assert_eq!(
            text(&[("sql", "SELECT a\nFROM\tt"), ("id", "7")], 60),
            ["sql", "  SELECT a", "  FROM    t", "id   7"]
        );
    }

    #[test]
    fn survives_empty_and_tiny() {
        assert_eq!(text(&[], 20), ["None."]);
        assert_eq!(text(&[], 3), ["Non", "e."]);
        assert!(!text(&[("작업", "이름")], 0).is_empty());
    }
}
