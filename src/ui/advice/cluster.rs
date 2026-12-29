//! Advice for the nodes of the Cluster view.

use super::settings::{Setting, option};
use super::{Advice, percent};
use crate::Lang;
use crate::api::Node;
use crate::diagnosis::{NodeFinding, NodeProblem};
use crate::ui::{format_bytes, format_duration};

pub fn advice(finding: &NodeFinding, lang: Lang) -> Advice {
    let node = finding.node.label();
    match &finding.problem {
        NodeProblem::HeapFull {
            used,
            max,
            gc_ratio,
            idle_managed,
        } => {
            let mut evidence = vec![used_of(*used, *max)];
            if let Some(gc) = gc_ratio {
                evidence.push(match lang {
                    Lang::En => format!("Garbage collection takes {} of the time", percent(*gc)),
                    Lang::Ko => format!("garbage collection에 쓰는 시간 {}", percent(*gc)),
                });
            }
            let headline = match lang {
                Lang::En => format!("Heap stays full: {node}"),
                Lang::Ko => format!("heap이 계속 가득 차 있습니다: {node}"),
            };
            let (actions, settings) = heap_steps(&finding.node, *idle_managed, lang);
            Advice {
                headline,
                evidence,
                actions,
                settings,
            }
        }
        NodeProblem::MetaspaceFull { used, max } => metaspace(&finding.node, *used, *max, lang),
        NodeProblem::HeartbeatLate { silent } => {
            let silent = format_duration(silent.as_millis() as i64);
            match lang {
                Lang::En => Advice {
                    headline: format!("No heartbeat: {node}"),
                    evidence: vec![format!("None arrived for {silent}")],
                    actions: strings(&[
                        "Check that the process and its machine are alive and reachable.",
                        "If they are, press Enter and search its Log for long pauses; a full heap is a common reason.",
                    ]),
                    settings: vec![option(
                        "heartbeat.timeout",
                        "raising it only delays noticing a dead TaskManager",
                    )],
                },
                Lang::Ko => Advice {
                    headline: format!("heartbeat가 오지 않습니다: {node}"),
                    evidence: vec![format!("{silent} 동안 받지 못했습니다")],
                    actions: strings(&[
                        "프로세스와 장비가 살아 있고 연결되는지 확인합니다.",
                        "살아 있다면 Enter를 눌러 Log에서 긴 정지를 찾습니다. 가득 찬 heap이 흔한 원인입니다.",
                    ]),
                    settings: vec![option(
                        "heartbeat.timeout",
                        "늘리면 죽은 TaskManager를 늦게 알아챌 뿐입니다",
                    )],
                },
            }
        }
        NodeProblem::TaskManagerLost { id, ago } => {
            let ago = format_duration(ago.as_millis() as i64);
            match lang {
                Lang::En => Advice {
                    headline: format!("A TaskManager disappeared: {id}"),
                    evidence: vec![format!("Noticed {ago} ago")],
                    actions: strings(&[
                        "Find out whether it was stopped on purpose, by a person, a deployment or an autoscaler. If it was, there is nothing to repair.",
                        "Otherwise search the JobManager's Log for its id, and read its own output with docker logs or kubectl logs.",
                        "Without an OutOfMemoryError there, check whether the system killed it for its memory: dmesg, or OOMKilled in kubectl describe pod.",
                    ]),
                    settings: vec![
                        option(
                            "taskmanager.memory.jvm-overhead.fraction",
                            "if the system killed it",
                        ),
                        option(
                            "taskmanager.memory.jvm-overhead.max",
                            "raise it as well if the fraction already reaches it",
                        ),
                    ],
                },
                Lang::Ko => Advice {
                    headline: format!("TaskManager가 사라졌습니다: {id}"),
                    evidence: vec![format!("{ago} 전에 확인")],
                    actions: strings(&[
                        "사람이나 배포 작업, autoscaler가 일부러 멈췄는지 확인합니다. 그렇다면 고칠 것은 없습니다.",
                        "아니라면 JobManager의 Log에서 이 id를 검색하고, docker logs나 kubectl logs로 TaskManager의 출력을 읽습니다.",
                        "거기에 OutOfMemoryError가 없으면 시스템이 메모리 때문에 죽였는지 확인합니다. dmesg나 kubectl describe pod의 OOMKilled를 봅니다.",
                    ]),
                    settings: vec![
                        option(
                            "taskmanager.memory.jvm-overhead.fraction",
                            "시스템이 죽인 경우에 늘립니다",
                        ),
                        option(
                            "taskmanager.memory.jvm-overhead.max",
                            "fraction이 이미 이 값에 닿아 있으면 함께 늘립니다",
                        ),
                    ],
                },
            }
        }
    }
}

fn strings(texts: &[&str]) -> Vec<String> {
    texts.iter().map(|text| (*text).to_owned()).collect()
}

fn used_of(used: i64, max: i64) -> String {
    let share = percent(used as f64 / max as f64);
    format!("{} / {}, {share}", format_bytes(used), format_bytes(max))
}

fn heap_steps(node: &Node, idle_managed: Option<i64>, lang: Lang) -> (Vec<String>, Vec<Setting>) {
    if *node == Node::JobManager {
        return match lang {
            Lang::En => (
                strings(&[
                    "Give the JobManager more heap. Many jobs, or checkpoints kept in the JobManager's memory, fill it.",
                ]),
                vec![
                    option("jobmanager.memory.heap.size", ""),
                    option(
                        "jobmanager.memory.process.size",
                        "instead of the above, to grow every part",
                    ),
                ],
            ),
            Lang::Ko => (
                strings(&[
                    "JobManager heap을 늘립니다. job이 많거나 체크포인트를 JobManager 메모리에 두면 가득 찹니다.",
                ]),
                vec![
                    option("jobmanager.memory.heap.size", ""),
                    option(
                        "jobmanager.memory.process.size",
                        "위 설정 대신 전체를 함께 키울 때",
                    ),
                ],
            ),
        };
    }
    let (actions, mut settings) = match lang {
        Lang::En => (
            strings(&[
                "Compare it with the other TaskManagers. If only this one is full, look for data skew in the job.",
                "Otherwise give tasks more heap before it ends in an OutOfMemoryError.",
            ]),
            vec![
                option("taskmanager.memory.task.heap.size", ""),
                option(
                    "taskmanager.memory.process.size",
                    "instead of the above, to grow every part",
                ),
            ],
        ),
        Lang::Ko => (
            strings(&[
                "다른 TaskManager와 비교합니다. 이 TaskManager만 가득 찼다면 job의 데이터 쏠림을 확인합니다.",
                "아니라면 OutOfMemoryError가 나기 전에 task heap을 늘립니다.",
            ]),
            vec![
                option("taskmanager.memory.task.heap.size", ""),
                option(
                    "taskmanager.memory.process.size",
                    "위 설정 대신 전체를 함께 키울 때",
                ),
            ],
        ),
    };
    if let Some(size) = idle_managed.map(format_bytes) {
        settings.push(match lang {
            Lang::En => option("taskmanager.memory.managed.fraction", format!("{size} is reserved but unused. Lowering it gives that to the heap, but only while task.heap.size and managed.size are not set, and RocksDB, batch and Python jobs need it")),
            Lang::Ko => option("taskmanager.memory.managed.fraction", format!("예약한 {size}를 쓰지 않고 있습니다. 줄이면 그만큼 heap으로 가지만, task.heap.size와 managed.size를 설정하지 않았을 때만 그렇습니다. RocksDB, batch, Python job에는 필요합니다")),
        });
    }
    (actions, settings)
}

fn metaspace(node: &Node, used: i64, max: i64, lang: Lang) -> Advice {
    let label = node.label();
    let name = match node {
        Node::JobManager => "jobmanager.memory.jvm-metaspace.size",
        Node::TaskManager(_) => "taskmanager.memory.jvm-metaspace.size",
    };
    let evidence = vec![used_of(used, max)];
    match lang {
        Lang::En => Advice {
            headline: format!("Metaspace is almost full: {label}"),
            evidence,
            actions: strings(&[
                "Raise the limit if the jobs really load that many classes.",
                "If it grows with every submission or restart, a job leaves old classes loaded. Restarting this process frees them.",
            ]),
            settings: vec![option(name, "")],
        },
        Lang::Ko => Advice {
            headline: format!("metaspace가 거의 찼습니다: {label}"),
            evidence,
            actions: strings(&[
                "job이 실제로 그만큼 많은 클래스를 쓴다면 한도를 늘립니다.",
                "제출이나 재시작 때마다 커진다면 job이 이전 클래스를 남기는 것입니다. 이 프로세스를 재시작하면 비워집니다.",
            ]),
            settings: vec![option(name, "")],
        },
    }
}
