use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::advice::{
    Advice, Current, advice, checkpoints_unavailable, exceptions_unavailable, labels, unmeasured,
};
use super::{MUTED, Scroll, clamp_scroll, ellipsize, message};
use crate::api::{Job, is_diagnosed_state};
use crate::diagnosis::{Diagnosis, Severity};
use crate::{Lang, ScannedJob};

const INDENT: usize = 2;
const LABEL_GAP: usize = 2;

pub fn severity_style(severity: Severity) -> Style {
    match severity {
        Severity::Critical => Style::new().red().bold(),
        Severity::Warning => Style::new().yellow().bold(),
    }
}

pub fn tab_title(diagnosis: Option<&Diagnosis>) -> Line<'static> {
    let mut findings = diagnosis.into_iter().flat_map(Diagnosis::confirmed);
    // Sorted with the most severe first, so the first one colors the count.
    match findings.next() {
        Some(worst) => Line::from(vec![
            Span::raw(" 4 Diagnosis "),
            Span::styled(
                format!("({}) ", 1 + findings.count()),
                severity_style(worst.severity()),
            ),
        ]),
        None => Line::from(" 4 Diagnosis "),
    }
}

/// The Jobs view's column: what `job_line` says about the job, in as little room as fits.
pub fn job_cell(job: &Job, scan: Option<&ScannedJob>) -> Span<'static> {
    if !is_diagnosed_state(&job.state) {
        return "-".fg(MUTED);
    }
    let Some(scan) = scan else {
        return "…".fg(MUTED);
    };
    let confirmed = || scan.diagnosis.iter().flat_map(Diagnosis::confirmed);
    if let Some(worst) = confirmed().next() {
        let count = confirmed().count();
        return Span::styled(format!("●{count}"), severity_style(worst.severity()));
    }
    match &scan.diagnosis {
        Some(diagnosis) if !scan.is_failing => {
            if diagnosis.pending().next().is_some() {
                "○".fg(MUTED)
            } else if diagnosis.has_gaps() {
                "?".fg(MUTED)
            } else {
                "ok".fg(MUTED)
            }
        }
        _ => "?".fg(MUTED),
    }
}

/// The selected job of the Jobs view in one line.
pub fn job_line(job: &Job, scan: Option<&ScannedJob>, lang: Lang, width: usize) -> Line<'static> {
    let labels = labels(lang);
    let text = match scan {
        _ if !is_diagnosed_state(&job.state) => labels.ended,
        None => labels.not_scanned,
        Some(scan) => match &scan.diagnosis {
            Some(diagnosis) if !scan.is_failing || diagnosis.confirmed().next().is_some() => {
                return summary_line(diagnosis, lang, width);
            }
            _ => labels.scan_failed,
        },
    };
    Line::from(ellipsize(text.fg(MUTED), width))
}

/// The one line shown above every section: the worst finding, or why there is none.
pub fn summary_line(diagnosis: &Diagnosis, lang: Lang, width: usize) -> Line<'static> {
    let confirmed = diagnosis.confirmed().next();
    let pending = diagnosis.pending().next();
    status_line(
        confirmed.map(|worst| (advice(worst, lang).headline, worst.severity())),
        pending.map(|finding| advice(finding, lang).headline),
        gaps(diagnosis, lang).into_iter().next(),
        labels(lang).clear,
        lang,
        width,
    )
}

/// The first of these that exists: a confirmed finding, one still being checked, what
/// could not be judged, and only then the all-clear.
pub fn status_line(
    confirmed: Option<(String, Severity)>,
    pending: Option<String>,
    gap: Option<String>,
    clear: &str,
    lang: Lang,
    width: usize,
) -> Line<'static> {
    let (text, style) = match (confirmed, pending, gap) {
        (Some((headline, severity)), _, _) => (format!("● {headline}"), severity_style(severity)),
        (None, Some(headline), _) => (
            format!("○ {}: {headline}", labels(lang).pending),
            Style::new().fg(MUTED),
        ),
        (None, None, Some(gap)) => (format!("○ {gap}"), Style::new().fg(MUTED)),
        (None, None, None) => (clear.to_owned(), Style::new().fg(MUTED)),
    };
    let fitted = ellipsize(Span::raw(text), width);
    Line::styled(fitted.content.into_owned(), style)
}

/// What could not be measured, so that silence is not mistaken for health.
fn gaps(diagnosis: &Diagnosis, lang: Lang) -> Vec<String> {
    let load = (!diagnosis.unmeasured.is_empty()).then(|| unmeasured(&diagnosis.unmeasured, lang));
    let checkpoints = diagnosis
        .checkpoint_error
        .as_deref()
        .map(|error| checkpoints_unavailable(error, lang));
    let exceptions = diagnosis
        .exception_error
        .as_deref()
        .map(|error| exceptions_unavailable(error, lang));
    let cause = (diagnosis.cause_unknown && exceptions.is_none())
        .then(|| labels(lang).cause_unknown.to_owned());
    cause
        .into_iter()
        .chain(exceptions)
        .chain(load)
        .chain(checkpoints)
        .collect()
}

pub fn render(
    frame: &mut Frame,
    area: Rect,
    diagnosis: Option<&Diagnosis>,
    (current, lang): (Current, Lang),
    scroll: &mut Scroll,
) {
    let Some(diagnosis) = diagnosis else {
        frame.render_widget(message(labels(lang).ended), area);
        return;
    };
    let width = usize::from(area.width.saturating_sub(2));
    let lines = lines(diagnosis, (current, lang), width);
    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    let mut title = " Diagnosis ".to_owned();
    if let Some(range) = clamp_scroll(scroll, rows, area.height.saturating_sub(2)) {
        title.push_str(&range);
    }
    frame.render_widget(
        Paragraph::new(lines)
            .scroll((scroll.top, 0))
            .block(Block::bordered().title(title)),
        area,
    );
}

fn lines(
    diagnosis: &Diagnosis,
    (current, lang): (Current, Lang),
    width: usize,
) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for finding in diagnosis.confirmed() {
        push_advice(
            &mut lines,
            &advice(finding, lang),
            finding.severity(),
            (current, lang),
            width,
        );
    }
    for finding in diagnosis.pending() {
        let text = format!(
            "{}: {}",
            labels(lang).pending,
            advice(finding, lang).headline
        );
        push_wrapped(&mut lines, "○ ", &text, width, Style::new().fg(MUTED));
    }
    let gaps = gaps(diagnosis, lang);
    if lines.is_empty() && gaps.is_empty() {
        lines.push(Line::from(labels(lang).clear));
    }
    for gap in gaps {
        push_wrapped(&mut lines, "○ ", &gap, width, Style::new().fg(MUTED));
    }
    lines
}

/// A finding in full, followed by an empty line.
pub fn push_advice(
    lines: &mut Vec<Line<'static>>,
    advice: &Advice,
    severity: Severity,
    (current, lang): (Current, Lang),
    width: usize,
) {
    let style = severity_style(severity);
    push_wrapped(lines, "● ", &advice.headline, width, style);
    push_details(lines, advice, (current, lang), width);
    lines.push(Line::default());
}

fn push_details(
    lines: &mut Vec<Line<'static>>,
    advice: &Advice,
    (current, lang): (Current, Lang),
    width: usize,
) {
    let labels = labels(lang);
    let numbered: Vec<String> = (1..)
        .zip(&advice.actions)
        .map(|(n, action)| format!("{n}. {action}"))
        .collect();
    let settings: Vec<String> = advice
        .settings
        .iter()
        .filter(|setting| !setting.is_applied(current))
        .map(|setting| setting.text(current, lang))
        .collect();
    let groups = [
        (labels.evidence, advice.evidence.clone()),
        (labels.actions, numbered),
        (labels.settings, settings),
    ];
    push_groups(lines, &groups, width);
}

/// Labels on the left, and beside each its items, wrapped.
pub fn push_groups(
    lines: &mut Vec<Line<'static>>,
    groups: &[(&'static str, Vec<String>)],
    width: usize,
) {
    let label_width = groups.iter().map(|(l, _)| l.width()).max().unwrap_or(0);
    let text_start = INDENT + label_width + LABEL_GAP;
    for (label, items) in groups {
        let mut label = Some(*label);
        for row in items
            .iter()
            .flat_map(|item| wrap_words(item, width.saturating_sub(text_start)))
        {
            let label = label.take().unwrap_or("");
            let padding = " ".repeat(text_start - INDENT - label.width());
            lines.push(Line::from(vec![
                " ".repeat(INDENT).into(),
                label.fg(MUTED),
                padding.into(),
                row.into(),
            ]));
        }
    }
}

fn push_wrapped(
    lines: &mut Vec<Line<'static>>,
    marker: &'static str,
    text: &str,
    width: usize,
    style: Style,
) {
    let mut prefix = marker;
    for row in wrap_words(text, width.saturating_sub(marker.width())) {
        lines.push(Line::styled(format!("{prefix}{row}"), style));
        prefix = "  ";
    }
}

/// Breaks between words, and inside a word only when it is wider than a whole row, as
/// some option names are on a narrow terminal.
pub(super) fn wrap_words(text: &str, width: usize) -> Vec<String> {
    let mut rows = Vec::new();
    let mut row = String::new();
    let mut used = 0;
    for word in text.split_whitespace() {
        let word_width = word.width();
        if used > 0 && used + 1 + word_width > width {
            rows.push(std::mem::take(&mut row));
            used = 0;
        }
        if used > 0 {
            row.push(' ');
            used += 1;
        }
        for ch in word.chars() {
            let ch_width = ch.width().unwrap_or(0);
            if used > 0 && used + ch_width > width {
                rows.push(std::mem::take(&mut row));
                used = 0;
            }
            row.push(ch);
            used += ch_width;
        }
    }
    rows.push(row);
    rows
}

#[cfg(test)]
mod tests {
    use super::wrap_words;

    #[test]
    fn wraps_between_words_and_splits_only_words_wider_than_a_row() {
        assert_eq!(wrap_words("raise the limit", 9), ["raise the", "limit"]);
        assert_eq!(wrap_words("병목 vertex 확인", 11), ["병목 vertex", "확인"]);
        assert_eq!(wrap_words("a abcdef", 4), ["a", "abcd", "ef"]);
        assert_eq!(wrap_words("", 4), [""]);
        assert_eq!(wrap_words("ab", 0), ["a", "b"]);
    }
}
