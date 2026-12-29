//! What a problem means, for someone who does not know Flink well.

use super::{Advice, advice, labels, node_advice};
use crate::Lang;
use crate::analysis::{Item, JobProblem, Origin};
use crate::diagnosis::{
    Bottleneck, CheckpointsFailing, Failure, FailureCause, Finding, NodeProblem,
};

pub struct Plain {
    pub what: String,
    pub impact: &'static str,
    pub first_step: Option<String>,
    pub evidence: Vec<String>,
    /// The headline the Diagnosis section and the Cluster view use, where it differs.
    pub term: Option<String>,
}

pub struct Labels {
    pub impact: &'static str,
    pub first_step: &'static str,
    pub evidence: &'static str,
    pub term: &'static str,
    pub place: &'static str,
    pub problem: &'static str,
}

pub fn plain_labels(lang: Lang) -> Labels {
    match lang {
        Lang::En => Labels {
            impact: "Effect",
            first_step: "Do first",
            evidence: "Evidence",
            term: "In Flink",
            place: "WHERE",
            problem: "PROBLEM",
        },
        Lang::Ko => Labels {
            impact: "영향",
            first_step: "먼저 할 일",
            evidence: "근거",
            term: "Flink 용어",
            place: "위치",
            problem: "문제",
        },
    }
}

pub fn plain(item: &Item, lang: Lang) -> Plain {
    let ((what, impact), advice) = match &item.origin {
        Origin::Job { problem, state, .. } => match problem {
            JobProblem::Found(finding) => (of_job(finding, state, lang), advice(finding, lang)),
            JobProblem::FailedWithoutCause => (
                (None, stopped(lang)),
                Advice {
                    headline: match lang {
                        Lang::En => "The job failed, and the reason is not known",
                        Lang::Ko => "job이 실패했고, 이유는 알 수 없습니다",
                    }
                    .into(),
                    evidence: Vec::new(),
                    actions: vec![labels(lang).cause_unknown.into()],
                    settings: Vec::new(),
                },
            ),
        },
        Origin::Node(finding) => (
            of_node(
                &finding.problem,
                finding.node == crate::api::Node::JobManager,
                lang,
            ),
            node_advice(finding, lang),
        ),
    };
    // A job can have the same problem in several vertices.
    let number = match &item.origin {
        Origin::Job {
            problem:
                JobProblem::Found(
                    Finding::Bottleneck(Bottleneck { vertex, .. })
                    | Finding::UnexplainedBackpressure { vertex, .. },
                ),
            ..
        } => format!("#{}: ", vertex.number),
        _ => String::new(),
    };
    let (what, term) = match what {
        Some(what) => (format!("{number}{what}"), Some(advice.headline)),
        None => (advice.headline, None),
    };
    Plain {
        what,
        impact,
        first_step: match reason_is_only_logged(&item.origin) {
            true => Some(search_first(lang).into()),
            false => advice.actions.into_iter().next(),
        },
        evidence: advice.evidence,
        term,
    }
}

/// Of a checkpoint that failed on its storage, Flink's REST API says no more than "Failure to
/// finalize checkpoint." (seen on 2.0 and 2.3). A failure that names its reason is not told
/// apart from that; its message is still shown as evidence.
fn reason_is_only_logged(origin: &Origin) -> bool {
    match origin {
        Origin::Job {
            problem: JobProblem::Found(finding),
            ..
        } => match finding {
            Finding::CheckpointsFailing(failing) => !failing.timed_out,
            Finding::Failure(failure) => failure.cause == FailureCause::CheckpointFailures,
            _ => false,
        },
        _ => false,
    }
}

fn search_first(lang: Lang) -> &'static str {
    match lang {
        Lang::En => {
            "Press the a key to look for the reason in the log. Flink's own pages often leave it out."
        }
        Lang::Ko => {
            "a를 눌러 로그에서 이유를 찾습니다. Flink 화면에는 이유가 나오지 않을 때가 많습니다."
        }
    }
}

/// `None` where the usual headline is plain enough.
type Words = (Option<&'static str>, &'static str);

fn stopped(lang: Lang) -> &'static str {
    match lang {
        Lang::En => "It has stopped, and produces nothing until someone starts it again.",
        Lang::Ko => "멈췄습니다. 누군가 다시 시작할 때까지 결과가 나오지 않습니다.",
    }
}

fn of_job(finding: &Finding, state: &str, lang: Lang) -> Words {
    match finding {
        Finding::Failure(failure) => (None, after_failure(failure, state, lang)),
        Finding::Bottleneck(bottleneck) => of_bottleneck(bottleneck, lang),
        Finding::UnexplainedBackpressure { .. } => match lang {
            Lang::En => (
                Some("Something holds back its data, and it is not clear what"),
                "Results may come late.",
            ),
            Lang::Ko => (
                Some("데이터 흐름이 막혀 있는데 원인이 분명하지 않습니다"),
                "결과가 늦어질 수 있습니다.",
            ),
        },
        Finding::CheckpointsFailing(CheckpointsFailing { latest_failed, .. }) => {
            match (lang, latest_failed) {
                (Lang::En, true) => (
                    Some("It cannot save the point it would recover from"),
                    "If it fails now, it goes back to an older point, or to the start if there is none.",
                ),
                (Lang::Ko, true) => (
                    Some("복구 지점을 저장하지 못하고 있습니다"),
                    "지금 실패하면 더 예전 지점으로 돌아갑니다. 저장된 지점이 없으면 처음부터 다시 합니다.",
                ),
                (Lang::En, false) => (
                    Some("Saving its recovery point failed lately, but works again"),
                    "If that comes back, a failure sets the job back further.",
                ),
                (Lang::Ko, false) => (
                    Some("최근 복구 지점을 저장하지 못했지만 지금은 됩니다"),
                    "다시 저장하지 못하면, 실패했을 때 더 많은 일을 다시 하게 됩니다.",
                ),
            }
        }
        Finding::CheckpointNearTimeout { .. } => match lang {
            Lang::En => (
                Some("It takes very long to save its recovery point"),
                "If it takes longer still, saving starts to fail.",
            ),
            Lang::Ko => (
                Some("복구 지점을 저장하는 데 너무 오래 걸립니다"),
                "더 오래 걸리면 저장에 실패하기 시작합니다.",
            ),
        },
        Finding::CheckpointsBackToBack { .. } => match lang {
            Lang::En => (
                Some("It is saving its recovery point almost all the time"),
                "That takes away from processing data.",
            ),
            Lang::Ko => (
                Some("거의 쉬지 않고 복구 지점을 저장하고 있습니다"),
                "그만큼 데이터 처리가 느려질 수 있습니다.",
            ),
        },
    }
}

fn after_failure(failure: &Failure, state: &str, lang: Lang) -> &'static str {
    if state == "FAILED" {
        return stopped(lang);
    }
    // Of several failures only the latest is marked as what took the job down.
    match (lang, failure.repeating, state != "RUNNING") {
        (Lang::En, true, _) => "Whenever it restarts, it produces nothing until it runs again.",
        (Lang::Ko, true, _) => "재시작할 때마다 다시 실행될 때까지 결과가 나오지 않습니다.",
        (Lang::En, false, true) => "It produces nothing until it runs again.",
        (Lang::Ko, false, true) => "다시 실행될 때까지 결과가 나오지 않습니다.",
        (Lang::En, false, false) => "It runs again, but the same can happen again.",
        (Lang::Ko, false, false) => "다시 실행 중이지만 같은 일이 또 생길 수 있습니다.",
    }
}

fn of_bottleneck(bottleneck: &Bottleneck, lang: Lang) -> Words {
    match (lang, bottleneck.waiting.is_empty(), bottleneck.is_skewed()) {
        (Lang::En, false, true) => (
            Some("It cannot keep up with its data: a few subtasks get most of the work"),
            "Results come later and later. More parallelism alone may not help.",
        ),
        (Lang::Ko, false, true) => (
            Some("일부 subtask에만 일이 몰려 데이터를 제때 처리하지 못합니다"),
            "결과가 점점 늦어질 수 있습니다. 병렬도만 높여서는 빨라지지 않을 수 있습니다.",
        ),
        (Lang::En, false, false) => (
            Some("It cannot keep up with its data"),
            "Results may come later and later.",
        ),
        (Lang::Ko, false, false) => (
            Some("들어오는 데이터를 제때 처리하지 못합니다"),
            "결과가 점점 늦어질 수 있습니다.",
        ),
        (Lang::En, true, _) => (
            Some("It is close to the most it can process"),
            "If more data comes in, results will be late.",
        ),
        (Lang::Ko, true, _) => (
            Some("처리할 수 있는 한계에 가깝습니다"),
            "데이터가 더 들어오면 결과가 늦어집니다.",
        ),
    }
}

fn of_node(problem: &NodeProblem, is_jobmanager: bool, lang: Lang) -> Words {
    match (problem, lang) {
        (NodeProblem::HeapFull { .. }, Lang::En) => (
            Some("Its memory stays full"),
            if is_jobmanager {
                "It gets slow and may go down, which stops every job."
            } else {
                "Its work gets slow, and it may go down. Then the jobs on it restart."
            },
        ),
        (NodeProblem::HeapFull { .. }, Lang::Ko) => (
            Some("메모리가 계속 가득 차 있습니다"),
            if is_jobmanager {
                "느려지다가 멈출 수 있고, 그러면 모든 job이 멈춥니다."
            } else {
                "느려지다가 멈출 수 있고, 그러면 여기서 돌던 job이 재시작합니다."
            },
        ),
        (NodeProblem::MetaspaceFull { .. }, Lang::En) => (
            Some("Its memory for program code is nearly full"),
            "The next job that starts or restarts here may fail.",
        ),
        (NodeProblem::MetaspaceFull { .. }, Lang::Ko) => (
            Some("프로그램 코드를 올릴 메모리가 거의 가득 찼습니다"),
            "다음에 여기서 시작하거나 재시작하는 job이 실패할 수 있습니다.",
        ),
        (NodeProblem::HeartbeatLate { .. }, Lang::En) => (
            Some("It does not respond"),
            "Flink will soon give it up. Then the jobs on it restart.",
        ),
        (NodeProblem::HeartbeatLate { .. }, Lang::Ko) => (
            Some("응답하지 않습니다"),
            "Flink가 곧 이 서버를 포기하고, 그러면 여기서 돌던 job이 재시작합니다.",
        ),
        (NodeProblem::TaskManagerLost { .. }, Lang::En) => (
            None,
            "The jobs on it restart. They stay down if the others have too few free slots.",
        ),
        (NodeProblem::TaskManagerLost { .. }, Lang::Ko) => (
            None,
            "여기서 돌던 job이 재시작합니다. 다른 TaskManager에 남은 slot이 모자라면 멈춰 있습니다.",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_running_job_is_said_to_run_again() {
        let older = Failure {
            cause: FailureCause::ExternalSystem,
            count: 1,
            repeating: false,
            job_is_down: false,
            age_ms: 0,
            at: 0,
            root: String::new(),
            task: None,
            endpoint: None,
            taskmanager: None,
            suspect_machine: false,
        };
        assert!(after_failure(&older, "RUNNING", Lang::En).starts_with("It runs again"));
        assert!(after_failure(&older, "RESTARTING", Lang::En).contains("nothing until"));
        assert_eq!(after_failure(&older, "FAILED", Lang::En), stopped(Lang::En));
    }

    #[test]
    fn a_checkpoint_that_failed_without_a_reason_points_to_the_log() {
        let first_step = |timed_out| {
            let failing = CheckpointsFailing {
                at: 0,
                failed: 1,
                finished: 1,
                latest_failed: true,
                timed_out,
                message: None,
                timeout_ms: 600_000,
                unaligned_is_an_option: false,
                bottleneck: None,
            };
            let item = Item {
                origin: Origin::Job {
                    jid: "j".into(),
                    name: "job".into(),
                    state: "RUNNING".into(),
                    problem: JobProblem::Found(Finding::CheckpointsFailing(failing)),
                },
                severity: crate::diagnosis::Severity::Critical,
                wait: None,
            };
            plain(&item, Lang::En).first_step.unwrap()
        };
        assert!(first_step(false).starts_with("Press the a key"));
        assert!(
            !first_step(true).starts_with("Press the a key"),
            "Flink says that one"
        );
    }
}
