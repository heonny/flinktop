//! Advice for a job's failures; the causes follow the exception table in GUIDE.md.

use super::Advice;
use super::settings::{Setting, note, option};
use crate::Lang;
use crate::diagnosis::{Failure, FailureCause};
use crate::ui::format_duration;

pub fn advice(failure: &Failure, lang: Lang) -> Advice {
    let (actions, settings) = steps(failure.cause, failure.repeating, lang);
    Advice {
        headline: headline(failure, lang),
        evidence: evidence(failure, lang),
        actions: actions.into_iter().map(str::to_owned).collect(),
        settings,
    }
}

fn headline(failure: &Failure, lang: Lang) -> String {
    let cause = cause_text(failure.cause, lang);
    match lang {
        Lang::En if failure.repeating => format!("The job keeps failing: {cause}"),
        Lang::En if failure.job_is_down => format!("The job went down: {cause}"),
        Lang::En => format!("The job failed recently: {cause}"),
        Lang::Ko if failure.repeating => format!("job이 실패를 반복합니다: {cause}"),
        Lang::Ko if failure.job_is_down => format!("job이 멈췄습니다: {cause}"),
        Lang::Ko => format!("job이 최근에 실패했습니다: {cause}"),
    }
}

pub fn cause_text(cause: FailureCause, lang: Lang) -> &'static str {
    match (cause, lang) {
        (FailureCause::HeapSpace, Lang::En) => "out of JVM heap",
        (FailureCause::HeapSpace, Lang::Ko) => "JVM heap 부족",
        (FailureCause::Metaspace, Lang::En) => "out of JVM metaspace",
        (FailureCause::Metaspace, Lang::Ko) => "JVM metaspace 부족",
        (FailureCause::DirectMemory, Lang::En) => "out of direct memory",
        (FailureCause::DirectMemory, Lang::Ko) => "direct memory 부족",
        (FailureCause::ThreadLimit, Lang::En) => "no more threads allowed",
        (FailureCause::ThreadLimit, Lang::Ko) => "thread를 더 만들 수 없음",
        (FailureCause::NetworkBuffers, Lang::En) => "not enough network buffers",
        (FailureCause::NetworkBuffers, Lang::Ko) => "network buffer 부족",
        (FailureCause::CheckpointFailures, Lang::En) => "too many failed checkpoints",
        (FailureCause::CheckpointFailures, Lang::Ko) => "체크포인트 실패 허용 횟수 초과",
        (FailureCause::NoSlots, Lang::En) => "not enough slots",
        (FailureCause::NoSlots, Lang::Ko) => "slot 부족",
        (FailureCause::TaskManagerLost, Lang::En) => "a TaskManager was lost",
        (FailureCause::TaskManagerLost, Lang::Ko) => "TaskManager 연결 끊김",
        (FailureCause::ExternalSystem, Lang::En) => "could not reach another system",
        (FailureCause::ExternalSystem, Lang::Ko) => "외부 시스템에 연결하지 못함",
        (FailureCause::Other, Lang::En) => "see the exception",
        (FailureCause::Other, Lang::Ko) => "exception 확인 필요",
    }
}

fn evidence(failure: &Failure, lang: Lang) -> Vec<String> {
    let age = format_duration(failure.age_ms);
    let count = failure.count;
    let mut evidence = vec![
        match lang {
            Lang::En if count > 1 => format!("{count} times within an hour, last {age} ago"),
            Lang::En => format!("{age} ago"),
            Lang::Ko if count > 1 => format!("1시간 안에 {count}번, 마지막은 {age} 전"),
            Lang::Ko => format!("{age} 전"),
        },
        failure.root.clone(),
    ];
    let place = match (&failure.task, &failure.endpoint) {
        (Some(task), Some(endpoint)) => Some(format!("{task}, {endpoint}")),
        (task, endpoint) => task.clone().or_else(|| endpoint.clone()),
    };
    evidence.extend(place);
    if failure.suspect_machine {
        evidence.push(
            match lang {
                Lang::En => "Always on this same TaskManager, so check that machine as well",
                Lang::Ko => "항상 같은 TaskManager에서 실패하므로 그 장비도 확인합니다",
            }
            .to_owned(),
        );
    }
    evidence
}

type Steps = (Vec<&'static str>, Vec<Setting>);

/// For a cause that was found elsewhere than in the exceptions.
pub fn first_step_of(cause: FailureCause, lang: Lang) -> &'static str {
    let (actions, _) = steps(cause, false, lang);
    actions.first().copied().unwrap_or_default()
}

fn steps(cause: FailureCause, repeating: bool, lang: Lang) -> Steps {
    match lang {
        Lang::En => steps_en(cause, repeating),
        Lang::Ko => steps_ko(cause, repeating),
    }
}

fn steps_en(cause: FailureCause, repeating: bool) -> Steps {
    match cause {
        FailureCause::HeapSpace => (
            vec![
                "Compare HEAP across TaskManagers in the Cluster view. If only one is full, look for data skew first.",
                "Check SIZE in 2 Checkpoints: if state keeps growing, add state TTL, because a larger heap only delays the next failure.",
                "Otherwise give tasks more heap.",
            ],
            vec![
                option(
                    "taskmanager.memory.task.heap.size",
                    "the heap for job code and hashmap state",
                ),
                option(
                    "taskmanager.memory.process.size",
                    "instead of the above, to grow every part",
                ),
                option(
                    "state.backend.type",
                    "rocksdb keeps large state on disk; switch through a canonical savepoint",
                ),
            ],
        ),
        FailureCause::Metaspace => (
            vec![
                "Restart the TaskManager to free it now.",
                "If it comes back after more restarts or submissions, a library in the job keeps old classes loaded: close its threads and clients in close().",
            ],
            vec![option(
                "taskmanager.memory.jvm-metaspace.size",
                "raise it if the job really loads that many classes",
            )],
        ),
        FailureCause::DirectMemory => (
            vec![
                "Find who allocates it in the stack trace in 3 Exceptions: usually a connector or client library.",
                "Reserve that much for it.",
            ],
            vec![option(
                "taskmanager.memory.task.off-heap.size",
                "0 by default, so nothing is set aside for job code",
            )],
        ),
        FailureCause::ThreadLimit => (
            vec![
                "Take a Thread Dump of the TaskManager and look for many threads with the same name: a client created per record or never closed.",
                "Check the process limit of the machine or container, such as ulimit -u or the pod's pids limit.",
            ],
            vec![note(
                "No Flink memory option fixes this: it is a limit of the operating system",
            )],
        ),
        FailureCause::NetworkBuffers => (
            vec!["Give the network more memory, or lower the parallelism that was raised last."],
            vec![
                option("taskmanager.memory.network.fraction", ""),
                option(
                    "taskmanager.memory.network.max",
                    "raise it as well if the fraction already reaches it",
                ),
            ],
        ),
        FailureCause::CheckpointFailures => (
            vec!["Find out in 2 Checkpoints why they fail; this restart is only the consequence."],
            vec![option(
                "execution.checkpointing.tolerable-failed-checkpoints",
                "raising it only hides the problem",
            )],
        ),
        FailureCause::NoSlots => (
            vec![
                "Check in the Cluster view whether a TaskManager is missing, and bring it back.",
                "If all are there, add a TaskManager or lower the job's parallelism.",
            ],
            vec![option(
                "taskmanager.numberOfTaskSlots",
                "only if CPU and memory are to spare",
            )],
        ),
        FailureCause::TaskManagerLost => (
            vec![
                "Look for an OutOfMemoryError in that TaskManager's log, or in docker logs or kubectl logs if it is gone.",
                "Without one, check whether the system killed it for its memory: dmesg, or OOMKilled in kubectl describe pod.",
            ],
            vec![
                option(
                    "taskmanager.memory.jvm-overhead.fraction",
                    "if the system killed it",
                ),
                option(
                    "taskmanager.memory.jvm-overhead.max",
                    "raise it as well if the fraction already reaches it",
                ),
                option(
                    "heartbeat.timeout",
                    "raising it only delays noticing a dead TaskManager",
                ),
            ],
        ),
        FailureCause::ExternalSystem => (
            vec!["Check that the system is up and reachable from the TaskManager's machine."],
            vec![option(
                "restart-strategy.exponential-delay.max-backoff",
                "longer waits give it time to recover",
            )],
        ),
        FailureCause::Other if repeating => (
            vec![
                "Read the stack trace in 3 Exceptions, starting from the last Caused by.",
                "Fix the job or its input: the failure returns after every restart.",
            ],
            vec![],
        ),
        FailureCause::Other => (
            vec!["Read the stack trace in 3 Exceptions, starting from the last Caused by."],
            vec![],
        ),
    }
}

fn steps_ko(cause: FailureCause, repeating: bool) -> Steps {
    match cause {
        FailureCause::HeapSpace => (
            vec![
                "Cluster 화면에서 TaskManager별 HEAP을 비교합니다. 한 대만 가득 찼다면 데이터 쏠림부터 확인합니다.",
                "2 Checkpoints에서 SIZE를 확인합니다. state가 계속 커지면 state TTL을 추가합니다. heap만 늘리면 다음 실패가 늦어질 뿐입니다.",
                "둘 다 아니면 task heap을 늘립니다.",
            ],
            vec![
                option(
                    "taskmanager.memory.task.heap.size",
                    "job 코드와 hashmap state가 쓰는 heap",
                ),
                option(
                    "taskmanager.memory.process.size",
                    "위 설정 대신 전체를 함께 키울 때",
                ),
                option(
                    "state.backend.type",
                    "rocksdb는 큰 state를 디스크에 둡니다. canonical savepoint를 거쳐 바꿉니다",
                ),
            ],
        ),
        FailureCause::Metaspace => (
            vec![
                "당장은 TaskManager를 재시작해 비웁니다.",
                "재시작이나 제출을 반복한 뒤 다시 생기면 job의 라이브러리가 이전 클래스를 붙잡고 있는 것입니다. close()에서 thread와 client를 정리합니다.",
            ],
            vec![option(
                "taskmanager.memory.jvm-metaspace.size",
                "job이 실제로 그만큼 많은 클래스를 쓸 때 늘립니다",
            )],
        ),
        FailureCause::DirectMemory => (
            vec![
                "3 Exceptions의 stack trace에서 누가 할당했는지 찾습니다. 대개 connector나 client 라이브러리입니다.",
                "그만큼을 따로 예약합니다.",
            ],
            vec![option(
                "taskmanager.memory.task.off-heap.size",
                "기본값이 0이라 job 코드 몫이 없습니다",
            )],
        ),
        FailureCause::ThreadLimit => (
            vec![
                "TaskManager의 Thread Dump에서 이름이 같은 thread가 많은지 봅니다. 레코드마다 만들거나 닫지 않은 client가 흔한 원인입니다.",
                "장비나 container의 프로세스 한도를 확인합니다. ulimit -u나 pod의 pids limit입니다.",
            ],
            vec![note(
                "Flink 메모리 설정으로는 풀리지 않습니다. 운영체제의 한도입니다",
            )],
        ),
        FailureCause::NetworkBuffers => (
            vec!["network memory를 늘리거나, 최근에 높인 병렬도를 낮춥니다."],
            vec![
                option("taskmanager.memory.network.fraction", ""),
                option(
                    "taskmanager.memory.network.max",
                    "fraction이 이미 이 값에 닿아 있으면 함께 늘립니다",
                ),
            ],
        ),
        FailureCause::CheckpointFailures => (
            vec!["2 Checkpoints에서 실패 원인을 찾습니다. 이번 재시작은 그 결과일 뿐입니다."],
            vec![option(
                "execution.checkpointing.tolerable-failed-checkpoints",
                "값을 늘리는 것은 문제를 가릴 뿐입니다",
            )],
        ),
        FailureCause::NoSlots => (
            vec![
                "Cluster 화면에서 빠진 TaskManager가 있는지 보고 복구합니다.",
                "모두 있다면 TaskManager를 추가하거나 job의 병렬도를 낮춥니다.",
            ],
            vec![option(
                "taskmanager.numberOfTaskSlots",
                "CPU와 메모리에 여유가 있을 때만 늘립니다",
            )],
        ),
        FailureCause::TaskManagerLost => (
            vec![
                "그 TaskManager의 log에서 OutOfMemoryError를 찾습니다. 이미 사라졌다면 docker logs나 kubectl logs를 봅니다.",
                "없다면 시스템이 메모리 때문에 죽였는지 확인합니다. dmesg나 kubectl describe pod의 OOMKilled를 봅니다.",
            ],
            vec![
                option(
                    "taskmanager.memory.jvm-overhead.fraction",
                    "시스템이 죽인 경우에 늘립니다",
                ),
                option(
                    "taskmanager.memory.jvm-overhead.max",
                    "fraction이 이미 이 값에 닿아 있으면 함께 늘립니다",
                ),
                option(
                    "heartbeat.timeout",
                    "늘리면 죽은 TaskManager를 늦게 알아챌 뿐입니다",
                ),
            ],
        ),
        FailureCause::ExternalSystem => (
            vec!["외부 시스템이 켜져 있고 TaskManager 장비에서 접근되는지 확인합니다."],
            vec![option(
                "restart-strategy.exponential-delay.max-backoff",
                "더 오래 기다리면 외부 시스템이 회복할 시간이 생깁니다",
            )],
        ),
        FailureCause::Other if repeating => (
            vec![
                "3 Exceptions에서 마지막 Caused by부터 stack trace를 읽습니다.",
                "job이나 입력을 고칩니다. 재시작할 때마다 같은 실패가 돌아옵니다.",
            ],
            vec![],
        ),
        FailureCause::Other => (
            vec!["3 Exceptions에서 마지막 Caused by부터 stack trace를 읽습니다."],
            vec![],
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_the_memory_option_of_each_out_of_memory_kind() {
        for (cause, option) in [
            (FailureCause::HeapSpace, "taskmanager.memory.task.heap.size"),
            (
                FailureCause::Metaspace,
                "taskmanager.memory.jvm-metaspace.size",
            ),
            (
                FailureCause::DirectMemory,
                "taskmanager.memory.task.off-heap.size",
            ),
            (
                FailureCause::NetworkBuffers,
                "taskmanager.memory.network.fraction",
            ),
            (
                FailureCause::TaskManagerLost,
                "taskmanager.memory.jvm-overhead.fraction",
            ),
        ] {
            let failure = Failure {
                cause,
                count: 1,
                repeating: false,
                job_is_down: true,
                age_ms: 0,
                at: 0,
                root: String::new(),
                task: None,
                endpoint: None,
                taskmanager: None,
                suspect_machine: false,
            };
            for lang in [Lang::En, Lang::Ko] {
                let settings = advice(&failure, lang).settings;
                assert!(settings[0].is_for(option), "{cause:?}");
            }
        }
    }
}
