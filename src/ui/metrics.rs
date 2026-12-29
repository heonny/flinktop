//! Metrics of the selected vertex with a sparkline of what they were while on screen.

use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Wrap};

use super::drilldown::{ScrollTable, render_scroll_table};
use super::{Scroll, column_widths, fitted_row, format_ago, sparkline};
use crate::api::{VertexMetric, VertexMetrics};
use crate::history::MetricHistory;

/// The filter as it is applied, and what is being typed after `/`.
#[derive(Clone, Copy)]
pub struct Filter<'a> {
    pub applied: &'a str,
    pub typing: Option<&'a str>,
}

pub fn filter_note(filter: Filter, shown: Option<(usize, usize)>) -> Line<'static> {
    if let Some(input) = filter.typing {
        return Line::from(vec![" /".bold(), input.to_owned().into(), "█ ".into()]);
    }
    let count = match shown {
        Some((shown, matching)) if shown < matching => format!(", first {shown} of {matching}"),
        _ => String::new(),
    };
    if filter.applied.is_empty() {
        Line::from(" / to choose others by name ")
    } else {
        Line::from(format!(" filter: {}{count} ", filter.applied))
    }
}

pub fn render(
    frame: &mut Frame,
    area: Rect,
    block: Block,
    metrics: &VertexMetrics,
    (filter, history): (Filter, &MetricHistory),
    scroll: &mut Scroll,
) {
    let shown = metrics.metrics.len();
    let block = block.title_bottom(filter_note(filter, Some((shown, metrics.matching))));
    if metrics.metrics.is_empty() {
        let text = if metrics.available == 0 {
            "Flink has not reported any metrics of this vertex yet."
        } else {
            "No metric has this in its name."
        };
        let text = Paragraph::new(text).wrap(Wrap { trim: true });
        frame.render_widget(text.block(block), area);
        return;
    }
    let widths = vec![
        Constraint::Fill(3),
        Constraint::Length(10),
        Constraint::Length(10),
        Constraint::Fill(2),
    ];
    let columns = column_widths(area, &widths);
    let history_width = columns.last().copied().unwrap_or(0);
    let rows = metrics.metrics.iter().map(|metric| {
        let sum = metric.sum.filter(|_| metric.is_additive());
        let cells = [
            Span::raw(name_end(&metric.name, columns[0].into())),
            Span::raw(value_text(metric, metric.max)),
            Span::raw(value_text(metric, sum)),
            sparkline(history.of(&metric.name), history_width.into()).cyan(),
        ];
        fitted_row(cells, &columns)
    });
    let table = ScrollTable {
        header: &["METRIC", "MAX", "SUM", "HISTORY"],
        rows: rows.collect(),
        widths,
    };
    render_scroll_table(frame, area, block, table, scroll);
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
    match value.abs() {
        v if v >= 1e12 => format!("{value:.1e}"),
        v if v >= 1e9 => format!("{:.1}G", value / 1e9),
        v if v >= 1e6 => format!("{:.1}M", value / 1e6),
        v if v >= 1e4 => format!("{:.1}k", value / 1e3),
        _ if value.fract() == 0.0 => format!("{value:.0}"),
        _ => format!("{value:.2}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cuts_a_long_name_at_its_start() {
        assert_eq!(name_end("Input.Buffers.inPoolUsage", 12), "…inPoolUsage");
        assert_eq!(name_end("inPoolUsage", 11), "inPoolUsage");
        assert_eq!(name_end("ab", 0), "…");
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
        assert_eq!(text("numRecordsIn", 9_999.0), "9999");
        assert_eq!(text("numRecordsIn", 12_345.0), "12.3k");
        assert_eq!(text("numBytesIn", 2.5e9), "2.5G");
        assert_eq!(text("currentInputWatermark", i64::MIN as f64), "-");
        assert_eq!(text("currentInputWatermark", i64::MAX as f64), "ended");
        assert!(text("currentInputWatermark", 1e12).ends_with("ago"));
    }
}
