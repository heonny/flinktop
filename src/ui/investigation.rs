use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Stylize;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph};

use super::advice::{plain, reason_text, thread_text};
use super::diagnosis::{push_groups, wrap_words};
use super::{MUTED, Scroll, clamp_scroll, ellipsize, format_bytes, progress_bar};
use crate::Lang;
use crate::api::Node;
use crate::investigation::log::{LogClue, Unusable};
use crate::investigation::{Clue, Investigation, StepState, Task, Trouble};

const BAR_WIDTH: usize = 20;

pub fn render(
    frame: &mut Frame,
    area: Rect,
    investigation: &Investigation,
    lang: Lang,
    scroll: &mut Scroll,
) {
    let width = area.width.saturating_sub(2).into();
    let mut lines: Vec<Line> = vec![
        ellipsize(plain(&investigation.item, lang).what.into(), width)
            .bold()
            .into(),
    ];
    lines.push(Line::default());
    lines.extend(
        investigation
            .steps
            .iter()
            .flat_map(|step| step_lines(&step.task, &step.state, lang, width)),
    );
    lines.push(Line::default());
    push_findings(&mut lines, investigation, lang, width);

    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    let mut block = Block::bordered().title(format!(" {} ", investigation.item.origin.label()));
    if let Some(range) = clamp_scroll(scroll, rows, area.height.saturating_sub(2)) {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
    let text = Paragraph::new(lines).scroll((scroll.top, 0)).block(block);
    frame.render_widget(text, area);
}

fn task_text(task: &Task, lang: Lang) -> String {
    match (task, lang) {
        (Task::Cluster, Lang::En) => "Read the cluster's clock and nodes".into(),
        (Task::Cluster, Lang::Ko) => "클러스터의 시각과 노드 읽기".into(),
        (Task::Log(node), Lang::En) => format!("Search the log of {}", node.label()),
        (Task::Log(node), Lang::Ko) => format!("{} 로그에서 찾기", node.label()),
        (Task::BusiestSubtask, Lang::En) => "Find the busiest subtask".into(),
        (Task::BusiestSubtask, Lang::Ko) => "가장 바쁜 subtask 찾기".into(),
        (Task::Threads, Lang::En) => "Look at what it is doing".into(),
        (Task::Threads, Lang::Ko) => "무엇을 하고 있는지 보기".into(),
    }
}

fn step_lines(task: &Task, state: &StepState, lang: Lang, width: usize) -> Vec<Line<'static>> {
    let text = task_text(task, lang);
    let (mark, note): (Span, Span) = match state {
        StepState::Waiting => ("○".fg(MUTED), "".into()),
        StepState::Done => ("✓".green(), "".into()),
        StepState::Skipped => (
            "-".fg(MUTED),
            match lang {
                Lang::En => "not done",
                Lang::Ko => "하지 않음",
            }
            .fg(MUTED),
        ),
        // What went wrong comes below, as it can be long.
        StepState::Failed(_) => ("!".yellow(), "".into()),
        StepState::Running { since, done, total } => {
            let secs = since.elapsed().as_secs();
            let progress = match (task, total) {
                (Task::Threads, Some(total)) => {
                    format!("{} {done}/{total}", progress_bar(*done, *total, BAR_WIDTH))
                }
                (_, Some(total)) => format!(
                    "{} {} / {}",
                    progress_bar(*done, *total, BAR_WIDTH),
                    size(*done),
                    size(*total)
                ),
                (_, None) => String::new(),
            };
            let time = match lang {
                Lang::En => format!("{progress}  {secs}s"),
                Lang::Ko => format!("{progress}  {secs}초"),
            };
            ("●".cyan(), time.trim_start().to_owned().into())
        }
    };
    let mut lines = vec![Line::from(vec![
        " ".into(),
        mark,
        format!(" {text}  ").into(),
        note,
    ])];
    if let StepState::Failed(trouble) = state {
        let rows = wrap_words(&trouble_text(trouble, lang), width.saturating_sub(4));
        lines.extend(
            rows.into_iter()
                .map(|row| format!("   {row}").yellow().into()),
        );
    }
    lines
}

fn size(bytes: u64) -> String {
    format_bytes(i64::try_from(bytes).unwrap_or(i64::MAX))
}

fn trouble_text(trouble: &Trouble, lang: Lang) -> String {
    match (trouble, lang) {
        (Trouble::Gone, Lang::En) => "It is no longer there, so Flink cannot show it.",
        (Trouble::Gone, Lang::Ko) => "이미 사라져서 Flink가 보여 줄 수 없습니다.",
        (Trouble::NotRunning, Lang::En) => "None of its subtasks runs at the moment.",
        (Trouble::NotRunning, Lang::Ko) => "지금 실행 중인 subtask가 없습니다.",
        (Trouble::NoAnswer, Lang::En) => "The JobManager does not answer.",
        (Trouble::NoAnswer, Lang::Ko) => "JobManager가 응답하지 않습니다.",
        (Trouble::UnknownClock, Lang::En) => "Flink did not tell its time zone.",
        (Trouble::UnknownClock, Lang::Ko) => "Flink가 시간대를 알려 주지 않았습니다.",
        (Trouble::Unusable(Unusable::NoTimes), Lang::En) => {
            "Its lines do not start with a time as Flink writes it."
        }
        (Trouble::Unusable(Unusable::NoTimes), Lang::Ko) => {
            "로그 줄이 Flink 기본 형식의 시각으로 시작하지 않습니다."
        }
        (Trouble::Unusable(Unusable::TooRecent), Lang::En) => {
            "What could be read of it begins after the problem. Log List may have an older file."
        }
        (Trouble::Unusable(Unusable::TooRecent), Lang::Ko) => {
            "읽을 수 있는 부분이 문제가 생긴 뒤부터입니다. Log List에 이전 파일이 있을 수 있습니다."
        }
        (Trouble::Unusable(Unusable::NothingThen), Lang::En) => {
            "It has no lines from around that time."
        }
        (Trouble::Unusable(Unusable::NothingThen), Lang::Ko) => "그 무렵에 기록된 줄이 없습니다.",
        (Trouble::Unusable(Unusable::Partial), Lang::En) => {
            "It begins shortly before the problem, so earlier lines may be missing."
        }
        (Trouble::Unusable(Unusable::Partial), Lang::Ko) => {
            "문제 직전부터 기록되어 있어 그 앞의 내용이 빠졌을 수 있습니다."
        }
        (Trouble::Error(error), _) => error,
    }
    .to_owned()
}

fn push_findings(
    lines: &mut Vec<Line<'static>>,
    investigation: &Investigation,
    lang: Lang,
    width: usize,
) {
    let (reason_label, step_label, evidence_label) = match lang {
        Lang::En => ("Likely", "Do first", "Evidence"),
        Lang::Ko => ("유력한 원인", "먼저 할 일", "근거"),
    };
    let mut groups = Vec::new();
    let mut reasons = Vec::new();
    let mut others = Vec::new();
    for clue in &investigation.clues {
        match clue {
            Clue::Threads(clue) => {
                let text = thread_text(clue, lang);
                let label = match (&text.first_step, lang) {
                    (Some(_), _) => reason_label,
                    (None, Lang::En) => "Result",
                    (None, Lang::Ko) => "결과",
                };
                groups.push((label, vec![text.what]));
                groups.push((step_label, text.first_step.into_iter().collect()));
                groups.push((evidence_label, text.evidence));
            }
            Clue::Log(node, clue) => match clue.reason {
                Some(reason) if !reasons.contains(&reason) => {
                    let text = reason_text(reason, lang);
                    reasons.push(reason);
                    groups.push((reason_label, vec![text.what]));
                    groups.push((step_label, vec![text.first_step]));
                    groups.push((evidence_label, log_lines(node, clue, lang)));
                }
                Some(_) => {}
                None => others.extend(log_lines(node, clue, lang)),
            },
        }
    }
    if !others.is_empty() {
        let label = match lang {
            Lang::En => "Also logged",
            Lang::Ko => "그 무렵 로그",
        };
        groups.push((label, others));
    }
    if groups.is_empty() {
        let text = match (
            lang,
            investigation.is_running(),
            investigation.is_complete(),
        ) {
            (Lang::En, true, _) => "Nothing found so far.",
            (Lang::Ko, true, _) => "아직 찾은 것이 없습니다.",
            (Lang::En, false, true) => "Nothing in the lines searched explains it further.",
            (Lang::Ko, false, true) => "찾아본 로그 줄에는 더 설명해 주는 내용이 없습니다.",
            (Lang::En, false, false) => "Nothing found, but not everything could be searched.",
            (Lang::Ko, false, false) => "찾은 것이 없지만, 전부 찾아보지는 못했습니다.",
        };
        lines.push(format!(" {text}").into());
        return;
    }
    push_groups(lines, &groups, width);
}

fn log_lines(node: &Node, clue: &LogClue, lang: Lang) -> Vec<String> {
    let times = match (clue.count, lang) {
        (1, _) => String::new(),
        (count, Lang::En) => format!(", {count} times"),
        (count, Lang::Ko) => format!(", {count}번"),
    };
    let head = format!("{} {}{times}: {}", clue.time, node.label(), clue.message);
    std::iter::once(head).chain(clue.root.clone()).collect()
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn shows_a_bar_only_where_the_size_is_known() {
        let line = |task, total| {
            let state = StepState::Running {
                since: Instant::now(),
                done: 1 << 20,
                total,
            };
            step_lines(&task, &state, Lang::En, 80)[0].to_string()
        };
        let log = || Task::Log(Node::JobManager);
        assert!(line(log(), Some(2 << 20)).contains(&"█".repeat(10)));
        assert!(line(log(), Some(2 << 20)).ends_with("0s"));
        assert!(!line(log(), None).contains('░'));
    }

    #[test]
    fn says_in_full_what_went_wrong() {
        let trouble = Trouble::Error("word ".repeat(40).trim_end().to_owned());
        let state = StepState::Failed(trouble);
        let lines = step_lines(&Task::Cluster, &state, Lang::En, 50);
        assert!(lines.iter().all(|line| line.width() <= 50));
        let words = lines
            .iter()
            .map(|line| line.to_string().matches("word").count());
        assert_eq!(words.sum::<usize>(), 40);
    }
}
