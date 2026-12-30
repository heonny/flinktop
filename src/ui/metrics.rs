//! Metrics of the selected vertex with a sparkline of what they were while on screen.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use ratatui::Frame;
use ratatui::crossterm::event::KeyCode;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};

use super::drilldown::{ScrollTable, render_scroll_table};
use super::hits::{self, Hit};
use super::{Scroll, bars, column_widths, fitted_row, format_ago, format_millis};
use crate::api::{MetricChoice, VertexMetric, VertexMetrics};
use crate::history::{MetricHistory, per_second};

/// The filter as it is applied, and what is being typed after `/`.
#[derive(Clone, Copy)]
pub struct Filter<'a> {
    pub applied: &'a MetricChoice,
    pub typing: Option<&'a str>,
}

/// The three choices that `m` goes through with the one that is on marked, and the filter.
/// `panel` is where it is the bottom title, for a click on a choice or on the filter;
/// `None` while a filter is typed elsewhere than in a panel.
pub fn filter_note(filter: Filter, panel: Option<Rect>) -> Line<'static> {
    let named = match filter.applied {
        MetricChoice::Named(text) => Some(text.as_str()),
        _ => None,
    };
    let is_on = [
        *filter.applied == MetricChoice::Usual,
        *filter.applied == MetricChoice::Custom,
        named.is_some(),
    ];
    let mut note = vec![" m ".into()];
    let panel = panel.filter(|panel| panel.height > 1);
    // After the corner of the frame and " m ".
    let mut x = panel.map_or(0, |panel| panel.x.saturating_add(4));
    let mut record = |width: usize, hit: Hit| {
        let width = u16::try_from(width).unwrap_or(u16::MAX);
        if let Some(panel) = panel
            && x.saturating_add(width) < panel.right()
        {
            hits::record(Rect::new(x, panel.bottom() - 1, width, 1), hit);
        }
        x = x.saturating_add(width);
    };
    for ((name, is_on), choice) in ["usual", "custom", "all"].into_iter().zip(is_on).zip(0..) {
        record(name.len() + 2, Hit::Metrics(choice));
        note.push(if is_on {
            format!(" {name} ").reversed()
        } else {
            format!(" {name} ").dim()
        });
    }
    note.push("  /".bold());
    record(" words of a name ".len() + 3, Hit::Key(KeyCode::Char('/')));
    note.push(match (filter.typing, named) {
        (Some(typed), _) => format!("{typed}█ ").into(),
        (None, Some(text)) if !text.is_empty() => format!("{text}  esc clears ").into(),
        _ => " words of a name ".dim(),
    });
    Line::from(note)
}

pub fn render(
    frame: &mut Frame,
    area: Rect,
    block: Block,
    metrics: &VertexMetrics,
    (filter, history): (Filter, &MetricHistory),
    scroll: &mut Scroll,
) {
    let block = block.title_bottom(filter_note(filter, Some(area)));
    if metrics.metrics.is_empty() {
        let text = if metrics.available == 0 {
            "Flink has not reported any metrics of this vertex yet."
        } else if *filter.applied == MetricChoice::Custom {
            "No custom metrics found in this vertex. Another may have some: j and k select it."
        } else {
            "No metric has all of these words in its name."
        };
        let text = Paragraph::new(text).wrap(Wrap { trim: true });
        frame.render_widget(text.block(block), area);
        return;
    }
    let widths = vec![
        Constraint::Fill(3),
        Constraint::Length(10),
        Constraint::Length(10),
        Constraint::Length(15),
        Constraint::Fill(2),
    ];
    let columns = column_widths(area, &widths);
    let history_width = columns.last().copied().unwrap_or(0);
    let rows = metrics.metrics.iter().enumerate().map(|(row, metric)| {
        let sum = metric.sum.filter(|_| metric.is_additive());
        let (range, chart) = history_text(metric, history, history_width.into());
        // A row that scrolls in faster than its value arrives.
        let value = |value| match metrics.loaded.contains(&row) {
            true => value_text(metric, value),
            false => "…".to_owned(),
        };
        let cells = [
            Span::raw(name_end(&metric.name, columns[0].into())),
            Span::raw(value(metric.max)),
            Span::raw(value(sum)),
            Span::raw(range),
            chart.cyan(),
        ];
        fitted_row(cells, &columns)
    });
    let table = ScrollTable {
        header: &["METRIC", "MAX", "SUM", "RANGE", "HISTORY"],
        rows: rows.collect(),
        widths,
    };
    render_scroll_table(frame, area, block, table, scroll);
}

/// The part of a chart's height that a value has to move by, relative to its size, so that a
/// small wobble does not look like a swing.
const LEAST_SPAN: f64 = 0.2;

/// The lowest and highest value of the chart, and the chart between them. A count that only
/// rises is drawn as how fast it does, and a watermark as how far it is behind.
fn history_text(metric: &VertexMetric, history: &MetricHistory, width: usize) -> (String, String) {
    let samples = history.of(&metric.name);
    let is_watermark = metric.name.ends_with("Watermark");
    let is_count = metric.is_count(samples.iter().map(|(_, value)| *value));
    let values: Vec<f64> = if is_count {
        per_second(samples)
    } else if is_watermark {
        samples.iter().filter_map(watermark_delay).collect()
    } else {
        samples.iter().map(|(_, value)| *value).collect()
    };
    let shown = &values[values.len().saturating_sub(width)..];
    if shown.is_empty() {
        return ("-".to_owned(), String::new());
    }
    let low = shown.iter().copied().fold(f64::INFINITY, f64::min);
    let high = shown.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let text = |value: f64| {
        if is_watermark {
            format_millis(value as i64)
        } else {
            short(value)
        }
    };
    let range = if text(low) == text(high) {
        text(low)
    } else {
        format!("{}-{}", text(low), text(high))
    };
    let unit = if is_count { "/s" } else { "" };

    let span = (high - low).max(high.abs() * LEAST_SPAN);
    // Just below the middle, where a steady value stays on one bar.
    let mut bottom = low - (span - (high - low)) * 0.45;
    if low >= 0.0 {
        bottom = bottom.max(0.0);
    }
    (range + unit, bars(shown, bottom, bottom + span))
}

/// In milliseconds; `None` before the first watermark and after the end of the input.
fn watermark_delay((at, watermark): &(Instant, f64)) -> Option<f64> {
    let is_time = *watermark > 0.0 && *watermark < i64::MAX as f64;
    let read_at = SystemTime::now().checked_sub(at.elapsed())?;
    let read_at = read_at.duration_since(UNIX_EPOCH).ok()?.as_millis() as f64;
    is_time.then(|| (read_at - watermark).max(0.0))
}

/// Names differ at their end, as in `Shuffle.Netty.Input.Buffers.inPoolUsage`, so a long
/// one is cut at its start.
fn name_end(name: &str, width: usize) -> String {
    let count = name.chars().count();
    if count <= width {
        return name.to_owned();
    }
    let end = name
        .chars()
        .skip(count - width.saturating_sub(1).min(count));
    std::iter::once('…').chain(end).collect()
}

/// Flink reports `Long.MIN_VALUE` for a watermark that has not arrived and
/// `Long.MAX_VALUE` for the end of the input.
fn value_text(metric: &VertexMetric, value: Option<f64>) -> String {
    let Some(value) = value else {
        return "-".to_owned();
    };
    if metric.name.ends_with("Watermark") {
        return match value {
            v if v <= 0.0 => "-".to_owned(),
            v if v >= i64::MAX as f64 => "ended".to_owned(),
            v => format_ago(v as i64),
        };
    }
    short(value)
}

fn short(value: f64) -> String {
    match value.abs() {
        v if v >= 1e12 => format!("{value:.1e}"),
        v if v >= 1e9 => format!("{:.1}G", value / 1e9),
        v if v >= 1e6 => format!("{:.1}M", value / 1e6),
        v if v >= 1e4 => format!("{:.1}k", value / 1e3),
        v if v >= 100.0 || value.fract() == 0.0 => format!("{value:.0}"),
        _ => format!("{value:.2}"),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::style::Modifier;

    use super::*;

    #[test]
    fn cuts_a_long_name_at_its_start() {
        assert_eq!(name_end("Input.Buffers.inPoolUsage", 12), "…inPoolUsage");
        assert_eq!(name_end("inPoolUsage", 11), "inPoolUsage");
        assert_eq!(name_end("ab", 0), "…");
    }

    fn drawn(name: &str, values: &[f64]) -> (String, String) {
        let metric = |value| VertexMetric {
            name: name.into(),
            max: Some(value),
            sum: Some(value),
        };
        let mut history = MetricHistory::default();
        let mut now = Instant::now();
        for value in values {
            let metrics = VertexMetrics {
                metrics: vec![metric(*value)],
                ..VertexMetrics::default()
            };
            history.record("j", "v", &metrics, now);
            now += Duration::from_secs(20);
        }
        history_text(&metric(0.0), &history, 4)
    }

    #[test]
    fn the_note_marks_the_choice_that_is_on_and_shows_the_filter() {
        let note = |applied: MetricChoice, typing: Option<&str>| {
            let filter = Filter {
                applied: &applied,
                typing,
            };
            let line = filter_note(filter, None);
            let on: Vec<String> = line
                .spans
                .iter()
                .filter(|span| span.style.add_modifier.contains(Modifier::REVERSED))
                .map(|span| span.content.trim().to_owned())
                .collect();
            (on.join(","), line.to_string())
        };

        assert_eq!(note(MetricChoice::Usual, None).0, "usual");
        assert_eq!(note(MetricChoice::Custom, None).0, "custom");
        let (on, text) = note(MetricChoice::Named(String::new()), None);
        assert_eq!((on.as_str(), text.contains("esc clears")), ("all", false));
        let (on, text) = note(MetricChoice::Named("kafka lag".into()), None);
        assert_eq!(on, "all");
        assert!(text.ends_with("/kafka lag  esc clears "), "{text}");
        let (_, text) = note(MetricChoice::Named("kafka".into()), Some("kafka l"));
        assert!(text.ends_with("/kafka l█ "), "{text}");
    }

    #[test]
    fn a_value_that_is_not_loaded_yet_is_left_open() {
        let metric = |name: &str| VertexMetric {
            name: name.into(),
            max: Some(1.0),
            sum: Some(1.0),
        };
        let metrics = VertexMetrics {
            metrics: vec![metric("loaded"), metric("waiting")],
            loaded: 0..1,
            available: 2,
        };
        let filter = Filter {
            applied: &MetricChoice::Named(String::new()),
            typing: None,
        };
        let mut terminal = Terminal::new(TestBackend::new(60, 6)).unwrap();
        terminal
            .draw(|frame| {
                let context = (filter, &MetricHistory::default());
                let (area, block) = (frame.area(), Block::bordered());
                render(
                    frame,
                    area,
                    block,
                    &metrics,
                    context,
                    &mut Scroll::default(),
                );
            })
            .unwrap();
        let screen = terminal.backend().to_string();
        let row = |name: &str| screen.lines().find(|line| line.contains(name)).unwrap();

        assert!(row("loaded").contains(" 1 "), "{screen}");
        assert!(
            row("waiting").contains("…") && !row("waiting").contains(" 1 "),
            "{screen}"
        );
    }

    #[test]
    fn a_chart_spans_what_the_values_did() {
        let text = |range: &str, chart: &str| (range.to_owned(), chart.to_owned());

        let rate = "numRecordsInPerSecond";
        assert_eq!(
            drawn(rate, &[1200.0, 1200.0, 1550.0, 1900.0]),
            text("1200-1900", "▁▁▅█")
        );
        assert_eq!(drawn(rate, &[1000.0, 1001.0]), text("1000-1001", "▄▄"));
        assert_eq!(drawn(rate, &[0.0, 0.0]), text("0", "▁▁"));
        assert_eq!(drawn(rate, &[]), text("-", ""));
        assert_eq!(
            drawn("numRecordsIn", &[9e6, 9e6, 9e6 + 200.0, 9e6 + 2200.0]),
            text("10-100/s", "▁█")
        );
    }

    #[test]
    fn a_watermark_is_drawn_as_how_far_it_is_behind() {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let behind = |seconds: f64| now.as_millis() as f64 - seconds * 1000.0;
        let name = "currentInputWatermark";
        let (range, chart) = drawn(name, &[i64::MIN as f64, behind(200.0)]);
        assert_eq!((range.as_str(), chart.chars().count()), ("3m 20s", 1));
        assert_eq!(drawn(name, &[i64::MIN as f64]).1, "");
    }

    #[test]
    fn writes_values_short_and_watermarks_as_an_age() {
        let text = |name: &str, value: f64| {
            let metric = VertexMetric {
                name: name.into(),
                max: None,
                sum: None,
            };
            value_text(&metric, Some(value))
        };

        assert_eq!(text("inPoolUsage", 0.25), "0.25");
        assert_eq!(text("numRecordsInPerSecond", 2577.18), "2577");
        assert_eq!(text("numRecordsIn", 9_999.0), "9999");
        assert_eq!(text("numRecordsIn", 12_345.0), "12.3k");
        assert_eq!(text("numBytesIn", 2.5e9), "2.5G");
        assert_eq!(text("currentInputWatermark", i64::MIN as f64), "-");
        assert_eq!(text("currentInputWatermark", i64::MAX as f64), "ended");
        assert!(text("currentInputWatermark", 1e12).ends_with("ago"));
    }
}
