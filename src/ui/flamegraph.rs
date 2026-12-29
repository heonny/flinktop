//! A flame graph as text: one row per frame, callers above what they call. A stack is
//! indented only where it branches, since most of its depth is a single line of calls.

use ratatui::Frame as Screen;
use ratatui::layout::Rect;
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};

use super::{MUTED, Scroll, clamp_scroll, ellipsize, format_ago};
use crate::api::{FlameGraph, FlameMode, Frame};

const BAR: usize = 10;

/// Frames below this share are summed up in one row.
const SMALLEST_SHARE: f64 = 0.01;

pub fn render(
    screen: &mut Screen,
    area: Rect,
    mut block: Block,
    (graph, mode): (&FlameGraph, FlameMode),
    scroll: &mut Scroll,
) {
    let (root, at) = match graph {
        FlameGraph::Sampled { root, at } => (root, *at),
        other => {
            let text = match other {
                FlameGraph::Disabled => {
                    "Flame graphs are off. Set rest.flamegraph.enabled: true in the cluster's \
                     configuration and restart it."
                }
                FlameGraph::Ended => "This vertex has ended, so there is nothing to sample.",
                _ => "Flink is sampling the threads, which takes some seconds...",
            };
            let text = Paragraph::new(text).wrap(Wrap { trim: true });
            screen.render_widget(text.block(block), area);
            return;
        }
    };
    let inner = block.inner(area);
    let lines: Vec<Line> = rows(root)
        .into_iter()
        .map(|row| line(&row, inner.width.into()))
        .collect();
    let note = format!(" {}, sampled {}, m: mode ", mode.title(), format_ago(at));
    block = block.title_bottom(note);
    if lines.is_empty() {
        let text = Paragraph::new("No samples in this mode.");
        screen.render_widget(text.block(block), area);
        return;
    }
    let count = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    if let Some(range) = clamp_scroll(scroll, count, inner.height) {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
    let text = Paragraph::new(lines).scroll((scroll.top, 0));
    screen.render_widget(text.block(block), area);
}

struct FlameRow {
    indent: usize,
    share: f64,
    name: String,
    /// Code of the job or a library rather than of Flink or Java.
    is_own: bool,
}

/// Without Flink's artificial root.
fn rows(root: &Frame) -> Vec<FlameRow> {
    let mut rows = Vec::new();
    if root.value > 0 {
        push_children(&mut rows, root, root.value as f64, 0);
    }
    rows
}

fn push_children(rows: &mut Vec<FlameRow>, parent: &Frame, total: f64, indent: usize) {
    let share = |frame: &Frame| frame.value as f64 / total;
    let mut children: Vec<&Frame> = parent.children.iter().collect();
    children.sort_by_key(|child| std::cmp::Reverse(child.value));
    let shown = children.partition_point(|child| share(child) >= SMALLEST_SHARE);
    let (shown, small) = children.split_at(shown);
    let child_indent = if shown.len() > 1 { indent + 1 } else { indent };
    for child in shown {
        rows.push(FlameRow {
            indent: child_indent,
            share: share(child),
            name: short_name(&child.name),
            is_own: is_own(&child.name),
        });
        push_children(rows, child, total, child_indent);
    }
    if !small.is_empty() {
        rows.push(FlameRow {
            indent: indent + 1,
            share: small.iter().map(|child| share(child)).sum(),
            name: format!("{} smaller", small.len()),
            is_own: false,
        });
    }
}

/// The class and method without the package; a line of -1 or -2 means that there is none.
fn short_name(name: &str) -> String {
    let name = name
        .strip_suffix(":-1")
        .or_else(|| name.strip_suffix(":-2"))
        .unwrap_or(name);
    let starts = std::iter::once(0).chain(name.match_indices('.').map(|(at, _)| at + 1));
    let class = starts
        .into_iter()
        .find(|start| name[*start..].starts_with(|c: char| c.is_uppercase()));
    name[class.unwrap_or(0)..].to_owned()
}

fn is_own(name: &str) -> bool {
    const OTHERS: [&str; 6] = [
        "java.",
        "javax.",
        "jdk.",
        "sun.",
        "com.sun.",
        "org.apache.flink.",
    ];
    !OTHERS.iter().any(|package| name.starts_with(package))
}

fn line(row: &FlameRow, width: usize) -> Line<'static> {
    let filled = ((row.share * BAR as f64).round() as usize).min(BAR);
    let percent = format!("{:>4.0}% ", row.share * 100.0);
    let bar = "█".repeat(filled) + &" ".repeat(BAR - filled);
    // Deep branches would leave no room for the name.
    let indent = " ".repeat(1 + row.indent.min(width / 3));
    let room = width.saturating_sub(percent.len() + BAR + indent.len());
    let name = ellipsize(Span::raw(row.name.clone()), room)
        .content
        .into_owned();
    Line::from(vec![
        percent.into(),
        bar.yellow(),
        indent.into(),
        if row.is_own {
            name.bold()
        } else {
            name.fg(MUTED)
        },
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(name: &str, value: i64, children: Vec<Frame>) -> Frame {
        Frame {
            name: name.into(),
            value,
            children,
        }
    }

    #[test]
    fn indents_only_branches_and_sums_up_what_is_tiny() {
        let root = frame(
            "root",
            1000,
            vec![frame(
                "java.lang.Thread.run:-1",
                1000,
                vec![
                    frame("a.B.small:1", 4, vec![]),
                    frame("a.B.tiny:1", 3, vec![]),
                    frame("shop.Orders.parse:12", 293, vec![]),
                    frame(
                        "x.Task.run:3",
                        700,
                        vec![frame("x.Task.wait:-2", 700, vec![])],
                    ),
                ],
            )],
        );

        let rows: Vec<_> = rows(&root)
            .iter()
            .map(|r| (r.indent, (r.share * 1000.0).round(), r.name.clone()))
            .collect();

        assert_eq!(
            rows,
            [
                (0, 1000.0, "Thread.run".to_owned()),
                (1, 700.0, "Task.run:3".to_owned()),
                (1, 700.0, "Task.wait".to_owned()),
                (1, 293.0, "Orders.parse:12".to_owned()),
                (1, 7.0, "2 smaller".to_owned()),
            ]
        );
        assert!(super::rows(&frame("root", 0, vec![])).is_empty());
    }

    #[test]
    fn tells_own_code_from_flink_and_java() {
        assert!(is_own("StreamExecCalc$16.processElement:-1"));
        assert!(is_own("shop.Orders.parse:12"));
        assert!(!is_own("org.apache.flink.runtime.taskmanager.Task.run:569"));
        assert_eq!(short_name("lower.case.only:3"), "lower.case.only:3");
    }
}
