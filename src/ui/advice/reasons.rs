//! What an investigation found, for someone who does not know Flink well.

use super::failures::{cause_text, first_step_of};
use crate::Lang;
use crate::diagnosis::FailureCause;
use crate::investigation::log::Reason;
use crate::investigation::threads::{Activity, ThreadClue};

pub struct ReasonText {
    pub what: String,
    pub first_step: String,
}

pub fn reason_text(reason: Reason, lang: Lang) -> ReasonText {
    let (what, first_step) = match (reason, lang) {
        (Reason::ContainerKilled, Lang::En) => (
            "The container was killed, most likely for using more memory than it may",
            "Give it more memory with taskmanager.memory.process.size. If its heap was not full, raise taskmanager.memory.jvm-overhead.fraction instead.",
        ),
        (Reason::ContainerKilled, Lang::Ko) => (
            "컨테이너가 강제로 종료됐습니다. 허용된 것보다 메모리를 많이 썼을 가능성이 큽니다",
            "taskmanager.memory.process.size로 메모리를 늘립니다. heap이 가득 차지 않았다면 taskmanager.memory.jvm-overhead.fraction을 높입니다.",
        ),
        (Reason::DiskFull, Lang::En) => (
            "A disk is full",
            "Free space on that machine, or point io.tmp.dirs to a larger disk.",
        ),
        (Reason::DiskFull, Lang::Ko) => (
            "디스크가 가득 찼습니다",
            "그 장비의 디스크를 비우거나 io.tmp.dirs를 더 큰 디스크로 옮깁니다.",
        ),
        (Reason::TooManyFiles, Lang::En) => (
            "Too many files are open",
            "Raise the limit of open files, ulimit -n, for the user that runs Flink.",
        ),
        (Reason::TooManyFiles, Lang::Ko) => (
            "열어 둔 파일이 너무 많습니다",
            "Flink를 실행하는 사용자의 파일 개수 한도인 ulimit -n을 높입니다.",
        ),
        (Reason::AccessDenied, Lang::En) => (
            "Flink could not use a file or directory it needs",
            "Check that the place named below exists, and that the user that runs Flink may read and write there.",
        ),
        (Reason::AccessDenied, Lang::Ko) => (
            "필요한 파일이나 디렉터리를 Flink가 쓰지 못했습니다",
            "아래에 나온 위치가 있는지, Flink를 실행하는 사용자가 거기서 읽고 쓸 수 있는지 확인합니다.",
        ),
        (Reason::ShutDown, Lang::En) => (
            "The TaskManager shut down in an orderly way: it was told to stop, or stopped itself after an error",
            "If you still have its log, look for \"Fatal error\" at the end. If there is none, find out who or what stopped it: a person, a deployment, or a platform such as Kubernetes or YARN.",
        ),
        (Reason::ShutDown, Lang::Ko) => (
            "TaskManager가 정상 절차로 종료됐습니다. 종료 지시를 받았거나, 오류가 나서 스스로 멈췄습니다",
            "로그가 남아 있다면 끝부분에서 \"Fatal error\"를 찾습니다. 없다면 누가 멈췄는지 확인합니다. 사람이나 배포 작업, 또는 Kubernetes나 YARN 같은 플랫폼일 수 있습니다.",
        ),
        (Reason::CheckpointExpired, Lang::En) => (
            "Saving the recovery point took longer than it may",
            "Open the latest failed one in 2 Checkpoints and look for the vertex that did not finish.",
        ),
        (Reason::CheckpointExpired, Lang::Ko) => (
            "복구 지점을 저장하는 데 허용된 시간보다 오래 걸렸습니다",
            "2 Checkpoints에서 최근 실패한 체크포인트를 열어 끝내지 못한 vertex를 찾습니다.",
        ),
        (Reason::Known(cause), Lang::En) => (cause_text(cause, lang), ""),
        (Reason::Known(cause), Lang::Ko) => (cause_text(cause, lang), ""),
    };
    // The names of causes are written to follow a colon.
    let mut chars = what.chars();
    let first = chars.next().into_iter().flat_map(char::to_uppercase);
    ReasonText {
        what: first.chain(chars).collect(),
        first_step: match reason {
            // The stack trace is in the log, and a lost TaskManager has no exceptions to open.
            Reason::Known(FailureCause::DirectMemory) => match lang {
                Lang::En => "Find who allocates it in the stack trace in that log: usually a connector or client library.",
                Lang::Ko => "그 로그의 stack trace에서 누가 할당했는지 찾습니다. 대개 connector나 client 라이브러리입니다.",
            },
            Reason::Known(cause) => first_step_of(cause, lang),
            _ => first_step,
        }
        .to_owned(),
    }
}

pub struct ThreadText {
    pub what: String,
    pub first_step: Option<String>,
    pub evidence: Vec<String>,
}

pub fn thread_text(clue: &ThreadClue, lang: Lang) -> ThreadText {
    let only = |what: &str| ThreadText {
        what: what.to_owned(),
        first_step: None,
        evidence: Vec::new(),
    };
    let (looks, activity, count, frame) = match (clue, lang) {
        (ThreadClue::Ambiguous, Lang::En) => {
            return only("Not known: another task of the same name runs in the same process");
        }
        (ThreadClue::Ambiguous, Lang::Ko) => {
            return only(
                "알 수 없습니다. 같은 프로세스에서 이름이 같은 다른 task가 실행되고 있습니다",
            );
        }
        (ThreadClue::NotFound, Lang::En) => {
            return only("Not known: its thread is no longer there. The job may have restarted");
        }
        (ThreadClue::NotFound, Lang::Ko) => {
            return only(
                "알 수 없습니다. 실행하던 thread가 없습니다. job이 재시작했을 수 있습니다",
            );
        }
        (ThreadClue::Idle { looks }, Lang::En) => {
            return only(&format!(
                "It did no work in any of {looks} looks. The load may have passed"
            ));
        }
        (ThreadClue::Idle { looks }, Lang::Ko) => {
            return only(&format!(
                "{looks}번 봤지만 일하고 있지 않았습니다. 부하가 지나갔을 수 있습니다"
            ));
        }
        (
            ThreadClue::Busy {
                looks,
                activity,
                count,
                frame,
            },
            _,
        ) => (looks, *activity, count, frame),
    };
    let (what, first_step) = activity_text(activity, frame.is_some(), lang);
    let seen = match lang {
        Lang::En => format!("Seen in {count} of {looks} looks at the busiest subtask"),
        Lang::Ko => format!("가장 바쁜 subtask를 {looks}번 봤을 때 {count}번 이 상태"),
    };
    ThreadText {
        what: what.to_owned(),
        first_step: Some(first_step.to_owned()),
        evidence: std::iter::once(seen).chain(frame.clone()).collect(),
    }
}

fn activity_text(activity: Activity, has_frame: bool, lang: Lang) -> (&'static str, &'static str) {
    match (activity, lang) {
        (Activity::Network, Lang::En) => (
            "It waits for another system to answer",
            "Check whether that system is slow. In the job, ask it for several records at once, with async I/O or batches, or cache its answers.",
        ),
        (Activity::Network, Lang::Ko) => (
            "다른 시스템의 응답을 기다리고 있습니다",
            "그 시스템이 느린지 확인합니다. job에서는 async I/O나 batch로 여러 건을 한꺼번에 요청하거나 응답을 cache합니다.",
        ),
        (Activity::State, Lang::En) => (
            "It reads or writes its state on disk",
            "Check in 2 Checkpoints whether the state keeps growing. If not, give it more managed memory or a faster disk.",
        ),
        (Activity::State, Lang::Ko) => (
            "디스크에 있는 state를 읽거나 쓰고 있습니다",
            "2 Checkpoints에서 state가 계속 커지는지 확인합니다. 아니라면 managed memory를 늘리거나 더 빠른 디스크를 씁니다.",
        ),
        (Activity::Serialization, Lang::En) => (
            "It converts records to and from bytes",
            "Make records smaller, and use types Flink knows, such as POJOs, instead of generic ones that need Kryo.",
        ),
        (Activity::Serialization, Lang::Ko) => (
            "레코드를 바이트로 변환하고 있습니다",
            "레코드를 줄이고, Kryo가 필요한 일반 타입 대신 POJO처럼 Flink가 아는 타입을 씁니다.",
        ),
        (Activity::Blocked, Lang::En) => (
            "It waits for a lock that another thread holds",
            "Look for a lock that tasks share, such as a synchronized method or a client used by all of them. More parallelism does not help here.",
        ),
        (Activity::Blocked, Lang::Ko) => (
            "다른 thread가 쥐고 있는 lock을 기다리고 있습니다",
            "synchronized 메서드나 함께 쓰는 client처럼 여러 task가 공유하는 lock을 찾습니다. 병렬도를 높여도 나아지지 않습니다.",
        ),
        (Activity::Waiting, _) if !has_frame => match lang {
            Lang::En => (
                "It waits, without computing",
                "Open the Thread Dump of its TaskManager in the Cluster view to see for what.",
            ),
            Lang::Ko => (
                "계산하지 않고 기다리고 있습니다",
                "Cluster 화면에서 그 TaskManager의 Thread Dump를 열어 무엇을 기다리는지 확인합니다.",
            ),
        },
        (Activity::Waiting, Lang::En) => (
            "It waits inside the job's or a library's code, without computing",
            "Look at what the code named below waits for: a pause or an answer.",
        ),
        (Activity::Waiting, Lang::Ko) => (
            "계산하지 않고 job이나 라이브러리 코드 안에서 기다리고 있습니다",
            "아래 코드가 무엇을 기다리는지 확인합니다. sleep이나 다른 곳의 응답일 수 있습니다.",
        ),
        (Activity::Computing, Lang::En) if has_frame => (
            "It is computing",
            "Look at the code named below first. If it cannot be made faster, raise the parallelism.",
        ),
        (Activity::Computing, Lang::Ko) if has_frame => (
            "계산하고 있습니다",
            "아래 코드를 먼저 봅니다. 더 빠르게 만들 수 없다면 병렬도를 높입니다.",
        ),
        (Activity::Computing, Lang::En) => (
            "It is busy inside Flink's own code, not in the job's",
            "Raise the parallelism of this vertex.",
        ),
        (Activity::Computing, Lang::Ko) => (
            "job 코드가 아니라 Flink 자체 코드에서 일하고 있습니다",
            "이 vertex의 병렬도를 높입니다.",
        ),
    }
}
