//! Puts a finding into words, in the language chosen with `--lang`. The advice follows
//! GUIDE.md and GUIDE.ko.md; change them together.

mod cluster;
mod failures;
mod plain;
mod reasons;
mod settings;

pub use cluster::advice as node_advice;
pub use plain::{plain, plain_labels};
pub use reasons::{reason_text, thread_text};
pub use settings::{Current, Setting};

use settings::option;

use super::format_millis;
use crate::Lang;
use crate::api::Node;
use crate::diagnosis::{Bottleneck, CheckpointsFailing, Finding, VertexRef};

pub struct Advice {
    pub headline: String,
    pub evidence: Vec<String>,
    pub actions: Vec<String>,
    pub settings: Vec<Setting>,
}

pub struct Labels {
    pub evidence: &'static str,
    pub actions: &'static str,
    pub settings: &'static str,
    pub pending: &'static str,
    pub clear: &'static str,
    pub ended: &'static str,
    pub not_scanned: &'static str,
    pub scan_failed: &'static str,
    pub cause_unknown: &'static str,
    pub cluster_clear: &'static str,
    pub watching_heartbeats: &'static str,
}

pub fn labels(lang: Lang) -> Labels {
    match lang {
        Lang::En => Labels {
            evidence: "Evidence",
            actions: "What to do",
            settings: "Settings",
            pending: "Checking whether this lasts",
            clear: "No bottleneck, checkpoint problem or recent failure found",
            ended: "This job finished or was canceled, so there is nothing to diagnose.",
            not_scanned: "This job has not been checked yet",
            scan_failed: "This job could not be loaded",
            cause_unknown: "The job failed, but Flink kept no exception. Search the JobManager's Log for the job id",
            cluster_clear: "No memory or heartbeat problem found",
            watching_heartbeats: "No memory problem found. Watching heartbeats for 30 seconds",
        },
        Lang::Ko => Labels {
            evidence: "근거",
            actions: "할 일",
            settings: "검토할 설정",
            pending: "계속되는지 확인하는 중",
            clear: "병목, 체크포인트 문제, 최근 실패를 찾지 못했습니다",
            ended: "완료됐거나 취소된 job이어서 진단하지 않습니다.",
            not_scanned: "아직 확인하지 않은 job입니다",
            scan_failed: "job을 읽지 못했습니다",
            cause_unknown: "job이 실패했지만 Flink에 남은 exception이 없습니다. JobManager의 Log에서 job id를 검색하세요",
            cluster_clear: "메모리나 heartbeat 문제를 찾지 못했습니다",
            watching_heartbeats: "메모리 문제는 찾지 못했습니다. heartbeat는 30초 동안 지켜보는 중입니다",
        },
    }
}

pub fn unmeasured(numbers: &[usize], lang: Lang) -> String {
    let vertices = vertex_list(numbers);
    match lang {
        Lang::En => {
            format!("Cannot judge the load of {vertices}: not running, or no busy time from Flink")
        }
        Lang::Ko => {
            format!(
                "{vertices}의 부하는 판단할 수 없습니다. 실행 중이 아니거나 Flink가 BUSY를 주지 않습니다"
            )
        }
    }
}

pub fn checkpoints_unavailable(error: &str, lang: Lang) -> String {
    match lang {
        Lang::En => format!("Cannot judge checkpoints: {error}"),
        Lang::Ko => format!("체크포인트를 판단할 수 없습니다: {error}"),
    }
}

pub fn exceptions_unavailable(error: &str, lang: Lang) -> String {
    match lang {
        Lang::En => format!("Cannot judge failures: {error}"),
        Lang::Ko => format!("실패 여부를 판단할 수 없습니다: {error}"),
    }
}

pub fn unmeasured_nodes(nodes: &[Node], lang: Lang) -> String {
    let labels: Vec<&str> = nodes.iter().map(Node::label).collect();
    let labels = labels.join(", ");
    match lang {
        Lang::En => format!("Cannot judge the memory of {labels}: no metrics from Flink"),
        Lang::Ko => {
            format!("{labels}의 메모리는 판단할 수 없습니다. Flink에서 지표를 받지 못했습니다")
        }
    }
}

pub fn advice(finding: &Finding, lang: Lang) -> Advice {
    match finding {
        Finding::Failure(failure) => failures::advice(failure, lang),
        Finding::Bottleneck(bottleneck) => bottleneck_advice(bottleneck, lang),
        Finding::UnexplainedBackpressure {
            vertex,
            backpressure,
        } => unexplained_backpressure(vertex, *backpressure, lang),
        Finding::CheckpointsFailing(failing) => checkpoints_failing(failing, lang),
        Finding::CheckpointNearTimeout {
            duration_ms,
            timeout_ms,
            unaligned_is_an_option,
            bottleneck,
        } => {
            let (duration, timeout) = (format_millis(*duration_ms), format_millis(*timeout_ms));
            let (headline, evidence) = match lang {
                Lang::En => (
                    "Checkpoints are getting close to their timeout".to_owned(),
                    format!("The latest one took {duration} of the {timeout} allowed"),
                ),
                Lang::Ko => (
                    "체크포인트 소요 시간이 timeout에 가까워지고 있습니다".to_owned(),
                    format!("최근 체크포인트가 {duration} 걸렸고, timeout은 {timeout}입니다"),
                ),
            };
            Advice {
                headline,
                evidence: vec![evidence],
                actions: slow_checkpoint_actions(*bottleneck, lang),
                settings: slow_checkpoint_settings(*unaligned_is_an_option, lang),
            }
        }
        Finding::CheckpointsBackToBack {
            average_ms,
            interval_ms,
        } => checkpoints_back_to_back(*average_ms, *interval_ms, lang),
    }
}

fn vertex_list(numbers: &[usize]) -> String {
    let labels: Vec<String> = numbers.iter().map(|n| format!("#{n}")).collect();
    labels.join(", ")
}

fn percent(ratio: f64) -> String {
    format!("{:.0}%", ratio * 100.0)
}

fn bottleneck_advice(b: &Bottleneck, lang: Lang) -> Advice {
    let VertexRef { number, name, .. } = &b.vertex;
    let waiting = vertex_list(&b.waiting);
    let headline = match (lang, b.waiting.is_empty()) {
        (Lang::En, false) => format!("#{number} is the bottleneck, {waiting} waiting: {name}"),
        (Lang::En, true) => format!("#{number} is close to its limit: {name}"),
        (Lang::Ko, false) => format!("병목은 #{number}, 기다리는 쪽은 {waiting}: {name}"),
        (Lang::Ko, true) => format!("#{number}의 처리 여유가 거의 없음: {name}"),
    };

    let mut evidence = vec![format!(
        "#{number} BUSY {}, BP {}",
        percent(b.busy),
        percent(b.backpressure)
    )];
    if !b.waiting.is_empty() {
        let worst = percent(b.waiting_backpressure);
        evidence.push(match lang {
            Lang::En => format!("{waiting} BP up to {worst}"),
            Lang::Ko => format!("{waiting} BP 최대 {worst}"),
        });
    }
    if let Some(average) = b.average_busy.filter(|_| b.is_skewed()) {
        let average = percent(average);
        evidence.push(match lang {
            Lang::En => {
                format!("Subtasks average {average} BUSY, so the load is on some of them only")
            }
            Lang::Ko => {
                format!("subtask 평균 BUSY는 {average}라서 일부 subtask에만 부하가 몰려 있습니다")
            }
        });
    }

    let (actions, settings) = if b.is_skewed() {
        skew_steps(*number, lang)
    } else {
        capacity_steps(b, lang)
    };
    Advice {
        headline,
        evidence,
        actions,
        settings,
    }
}

fn skew_steps(number: usize, lang: Lang) -> (Vec<String>, Vec<Setting>) {
    let actions = match lang {
        Lang::En => vec![
            format!("In 1 Vertices, select #{number} and press ] until BackPressure shows which subtasks are busy."),
            "Compare their records in SubTasks. If they receive far more, fix the key distribution in the job.".to_owned(),
            "If the records are even, check the host those subtasks run on in the Cluster view.".to_owned(),
            "Do not start with parallelism: one hot key still lands on one subtask.".to_owned(),
        ],
        Lang::Ko => vec![
            format!("1 Vertices에서 #{number} 행을 선택하고 BackPressure 탭이 나올 때까지 ]를 눌러 바쁜 subtask를 찾습니다."),
            "SubTasks 탭에서 레코드 수를 비교합니다. 바쁜 subtask만 훨씬 많이 받으면 job에서 key 분포를 고칩니다.".to_owned(),
            "레코드 수가 고르면 그 subtask가 도는 장비를 Cluster 화면에서 확인합니다.".to_owned(),
            "병렬도부터 높이지는 마세요. 뜨거운 key 하나는 그대로 subtask 하나에 몰립니다.".to_owned(),
        ],
    };
    (actions, Vec::new())
}

fn capacity_steps(b: &Bottleneck, lang: Lang) -> (Vec<String>, Vec<Setting>) {
    let mut actions = Vec::new();
    let mut settings = Vec::new();
    if b.is_last {
        actions.push(match lang {
            Lang::En => "This is the last vertex, so check the system it writes to first. More parallelism helps only if that system can take more writes.",
            Lang::Ko => "마지막 vertex이므로 데이터를 쓰는 외부 시스템부터 확인합니다. 외부 시스템이 쓰기를 더 받을 수 있을 때만 병렬도를 높이는 효과가 있습니다.",
        }.to_owned());
    }
    let parallelism = b.parallelism;
    if b.is_at_max_parallelism() {
        actions.push(match lang {
            Lang::En => format!("Make its processing cheaper. Parallelism {parallelism} is already the maximum for this job."),
            Lang::Ko => format!("처리 비용을 줄입니다. 병렬도는 이미 이 job의 최댓값인 {parallelism}입니다."),
        });
        settings.push(option(
            "pipeline.max-parallelism",
            match lang {
                Lang::En => {
                    "raising it means keyed state cannot be restored from existing savepoints"
                }
                Lang::Ko => "값을 바꾸면 기존 savepoint에서 keyed state를 복원할 수 없습니다",
            },
        ));
        return (actions, settings);
    }
    if b.needs_more_slots {
        actions.push(
            match lang {
                Lang::En => {
                    "Add a TaskManager or slots first: the cluster has no free slot to grow into."
                }
                Lang::Ko => {
                    "TaskManager나 slot을 먼저 늘립니다. 지금은 클러스터에 남은 slot이 없습니다."
                }
            }
            .to_owned(),
        );
        settings.push(option(
            "taskmanager.numberOfTaskSlots",
            match lang {
                Lang::En => "only if the Cluster view shows CPU and memory to spare",
                Lang::Ko => "Cluster 화면에서 CPU와 메모리에 여유가 있을 때만 늘립니다",
            },
        ));
    }
    actions.push(match lang {
        Lang::En => {
            format!("Raise its parallelism above {parallelism}, or make its processing cheaper.")
        }
        Lang::Ko => format!("병렬도를 현재 {parallelism}보다 높이거나 처리 비용을 줄입니다."),
    });
    let max = b.max_parallelism;
    settings.push(settings::note(&match lang {
        Lang::En if max > 0 => format!("setParallelism on this operator, up to {max}"),
        Lang::En => "setParallelism on this operator".to_owned(),
        Lang::Ko if max > 0 => format!("이 operator의 setParallelism, 최대 {max}"),
        Lang::Ko => "이 operator의 setParallelism".to_owned(),
    }));
    settings.push(option(
        "parallelism.default",
        match lang {
            Lang::En => "for every operator whose parallelism the job does not set",
            Lang::Ko => "job에서 병렬도를 정하지 않은 모든 operator에 적용됩니다",
        },
    ));
    (actions, settings)
}

fn unexplained_backpressure(vertex: &VertexRef, backpressure: f64, lang: Lang) -> Advice {
    let VertexRef { number, name, .. } = vertex;
    let bp = percent(backpressure);
    match lang {
        Lang::En => Advice {
            headline: format!("#{number} is held back, but no busy vertex explains it: {name}"),
            evidence: vec![format!("#{number} BP {bp}, and no vertex reading from it is 80% BUSY")],
            actions: vec![
                format!("In 1 Vertices, open BackPressure for the vertices whose INPUT is {number} and look for one hot subtask."),
                "Take a Thread Dump of their TaskManager: a task that waits for an external system may not count as busy.".to_owned(),
            ],
            settings: Vec::new(),
        },
        Lang::Ko => Advice {
            headline: format!("#{number} vertex가 막혀 있지만 원인이 될 만큼 바쁜 vertex가 없음: {name}"),
            evidence: vec![format!("#{number} BP {bp}, 이 vertex를 읽는 쪽에 BUSY 80% 이상인 vertex가 없습니다")],
            actions: vec![
                format!("1 Vertices에서 INPUT이 {number}인 vertex의 BackPressure 탭을 열고 뜨거운 subtask가 있는지 봅니다."),
                "그 vertex가 도는 TaskManager의 Thread Dump를 봅니다. 외부 시스템을 기다리는 task는 바쁜 것으로 집계되지 않을 수 있습니다.".to_owned(),
            ],
            settings: Vec::new(),
        },
    }
}

fn checkpoints_failing(f: &CheckpointsFailing, lang: Lang) -> Advice {
    let CheckpointsFailing {
        failed, finished, ..
    } = f;
    let headline = match (lang, f.latest_failed) {
        (Lang::En, true) => "Checkpoints are failing".to_owned(),
        (Lang::En, false) => "Checkpoints failed recently, but the latest one completed".to_owned(),
        (Lang::Ko, true) => "체크포인트가 실패하고 있습니다".to_owned(),
        (Lang::Ko, false) => "최근 체크포인트가 실패했지만 마지막은 성공했습니다".to_owned(),
    };
    let mut evidence = vec![match lang {
        Lang::En => format!("{failed} of the last {finished} failed"),
        Lang::Ko => format!("최근 {finished}개 중 {failed}개 실패"),
    }];
    evidence.extend(f.message.clone());
    if f.timed_out {
        let timeout = format_millis(f.timeout_ms);
        evidence.push(match lang {
            Lang::En => format!("The timeout is {timeout}"),
            Lang::Ko => format!("timeout은 {timeout}입니다"),
        });
        return Advice {
            headline,
            evidence,
            actions: slow_checkpoint_actions(f.bottleneck, lang),
            settings: slow_checkpoint_settings(f.unaligned_is_an_option, lang),
        };
    }
    let (actions, settings) = match lang {
        Lang::En => (
            vec![
                "Open 2 Checkpoints and select the failed row to read its message.".to_owned(),
                "Search the JobManager's Log for the checkpoint id to find the task or storage error behind it.".to_owned(),
            ],
            option("execution.checkpointing.tolerable-failed-checkpoints", "raising it only hides the problem"),
        ),
        Lang::Ko => (
            vec![
                "2 Checkpoints에서 실패한 행을 선택해 메시지를 읽습니다.".to_owned(),
                "JobManager의 Log에서 체크포인트 id를 검색해 원인이 된 task나 저장소 오류를 찾습니다.".to_owned(),
            ],
            option("execution.checkpointing.tolerable-failed-checkpoints", "값을 늘리는 것은 문제를 가릴 뿐입니다"),
        ),
    };
    Advice {
        headline,
        evidence,
        actions,
        settings: vec![settings],
    }
}

fn slow_checkpoint_actions(bottleneck: Option<usize>, lang: Lang) -> Vec<String> {
    let first = match (lang, bottleneck) {
        (Lang::En, Some(n)) => format!("Fix the bottleneck at #{n} first: barriers wait behind the records queued for it."),
        (Lang::En, None) => "Check BP in 1 Vertices: under back pressure, barriers wait behind queued records.".to_owned(),
        (Lang::Ko, Some(n)) => format!("#{n}의 병목부터 해결합니다. barrier가 그 앞에 쌓인 레코드 뒤에서 기다립니다."),
        (Lang::Ko, None) => "1 Vertices에서 BP를 확인합니다. back pressure가 있으면 barrier가 쌓인 레코드 뒤에서 기다립니다.".to_owned(),
    };
    let second = match lang {
        Lang::En => "Check SIZE in 2 Checkpoints: if it keeps growing, add state TTL in the job.",
        Lang::Ko => {
            "2 Checkpoints에서 SIZE를 확인합니다. 계속 커지면 job 코드에 state TTL을 추가합니다."
        }
    };
    vec![first, second.to_owned()]
}

fn slow_checkpoint_settings(unaligned_is_an_option: bool, lang: Lang) -> Vec<Setting> {
    let mut settings = Vec::new();
    if unaligned_is_an_option {
        settings.push(match lang {
            Lang::En => option(
                "execution.checkpointing.unaligned.enabled",
                "true, so barriers overtake queued records",
            ),
            Lang::Ko => option(
                "execution.checkpointing.unaligned.enabled",
                "true로 두면 barrier가 쌓인 레코드를 앞질러 갑니다",
            ),
        });
    }
    settings.push(match lang {
        Lang::En => option(
            "execution.checkpointing.timeout",
            "raise it if checkpoints are slow for a reason you accept",
        ),
        Lang::Ko => option(
            "execution.checkpointing.timeout",
            "오래 걸리는 이유를 받아들일 수 있을 때 늘립니다",
        ),
    });
    settings
}

fn checkpoints_back_to_back(average_ms: i64, interval_ms: i64, lang: Lang) -> Advice {
    let (average, interval) = (format_millis(average_ms), format_millis(interval_ms));
    match lang {
        Lang::En => Advice {
            headline: "Checkpoints run back to back".to_owned(),
            evidence: vec![format!(
                "They take {average} on average, but one is due every {interval}"
            )],
            actions: vec![
                "Leave time between checkpoints so the job is not always taking one.".to_owned(),
            ],
            settings: vec![
                option(
                    "execution.checkpointing.interval",
                    format!("above {average}"),
                ),
                option(
                    "execution.checkpointing.min-pause",
                    "a guaranteed gap after each checkpoint",
                ),
            ],
        },
        Lang::Ko => Advice {
            headline: "체크포인트가 쉬지 않고 이어집니다".to_owned(),
            evidence: vec![format!("평균 {average} 걸리는데 주기는 {interval}입니다")],
            actions: vec![
                "job이 계속 체크포인트만 하지 않도록 체크포인트 사이에 간격을 둡니다.".to_owned(),
            ],
            settings: vec![
                option(
                    "execution.checkpointing.interval",
                    format!("{average}보다 길게 설정합니다"),
                ),
                option(
                    "execution.checkpointing.min-pause",
                    "한 체크포인트가 끝난 뒤 보장할 간격입니다",
                ),
            ],
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bottleneck() -> Bottleneck {
        Bottleneck {
            vertex: VertexRef {
                id: "v3".into(),
                number: 3,
                name: "Join".into(),
            },
            busy: 0.98,
            average_busy: Some(0.95),
            backpressure: 0.02,
            waiting: vec![1, 2],
            waiting_backpressure: 0.85,
            parallelism: 4,
            max_parallelism: 128,
            is_last: false,
            needs_more_slots: false,
        }
    }

    fn text(advice: &Advice) -> String {
        let nothing_known = Current {
            cluster: None,
            job: None,
            taskmanagers: &[],
        };
        let settings = advice
            .settings
            .iter()
            .map(|s| s.text(nothing_known, Lang::En));
        [&advice.evidence, &advice.actions]
            .into_iter()
            .flatten()
            .cloned()
            .chain(settings)
            .fold(advice.headline.clone(), |all, line| all + "\n" + &line)
    }

    #[test]
    fn suggests_parallelism_only_when_it_can_help() {
        for lang in [Lang::En, Lang::Ko] {
            let even = text(&bottleneck_advice(&bottleneck(), lang));
            assert!(even.contains("setParallelism") && even.contains("128"));
            assert!(!even.contains("numberOfTaskSlots"));

            let skewed = Bottleneck {
                average_busy: Some(0.3),
                ..bottleneck()
            };
            assert!(!text(&bottleneck_advice(&skewed, lang)).contains("setParallelism"));

            let at_max = Bottleneck {
                max_parallelism: 4,
                ..bottleneck()
            };
            assert!(!text(&bottleneck_advice(&at_max, lang)).contains("setParallelism"));

            let no_slots = Bottleneck {
                needs_more_slots: true,
                ..bottleneck()
            };
            assert!(text(&bottleneck_advice(&no_slots, lang)).contains("numberOfTaskSlots"));
        }
    }

    #[test]
    fn points_a_timed_out_checkpoint_at_the_bottleneck() {
        let failing = CheckpointsFailing {
            at: 0,
            failed: 2,
            finished: 10,
            latest_failed: true,
            timed_out: true,
            message: Some("Checkpoint expired before completing.".into()),
            timeout_ms: 60_000,
            unaligned_is_an_option: false,
            bottleneck: Some(3),
        };
        for lang in [Lang::En, Lang::Ko] {
            let advice = checkpoints_failing(&failing, lang);
            assert!(advice.actions[0].contains("#3"));
            assert!(!text(&advice).contains("unaligned.enabled"));
        }
    }
}
