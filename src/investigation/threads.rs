//! What a task is busy with, from a few looks at its thread.

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Activity {
    /// Waiting for another system to answer.
    Network,
    State,
    Serialization,
    /// Waiting for a lock that another thread holds.
    Blocked,
    /// Waiting for a future or a timer.
    Waiting,
    Computing,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ThreadClue {
    /// Tasks of the same name run in the same process, as when a job was submitted twice.
    Ambiguous,
    NotFound,
    /// In none of the looks did it work.
    Idle {
        looks: usize,
    },
    Busy {
        looks: usize,
        /// What it did most often, and in how many of the looks.
        activity: Activity,
        count: usize,
        /// The code nearest to that which is neither Java's nor Flink's.
        frame: Option<String>,
    },
}

/// Stands before the frames of a thread that has to wait for a lock, which none of them says.
const BLOCKED: &str = "java.lang.Thread.State.BLOCKED";

/// In order: a client that waits for an answer is seen in the socket, whatever called it.
const ACTIVITY_FRAMES: [(Activity, &[&str]); 5] = [
    (Activity::Blocked, &[BLOCKED]),
    (
        Activity::Network,
        &[
            "sun.nio.ch.SocketDispatcher.read",
            "sun.nio.ch.NioSocketImpl.",
            "sun.nio.ch.SocketChannelImpl.",
            "java.net.SocketInputStream.",
            "java.net.PlainSocketImpl.",
            WAITS_FOR_ASYNC_IO,
        ],
    ),
    (Activity::State, &["org.rocksdb.", "org.forstdb."]),
    (
        Activity::Serialization,
        &[
            "com.esotericsoftware.kryo.",
            "org.apache.flink.api.java.typeutils.runtime.",
            "org.apache.flink.api.common.typeutils.",
        ],
    ),
    (
        Activity::Waiting,
        &[
            "java.lang.Thread.sleep",
            "java.lang.Object.wait",
            "Unsafe.park",
        ],
    ),
];

/// A task without input, or one that cannot pass on its output, does no work.
/// Waits in the mailbox like an idle task, but because as many requests are open as it may have.
const WAITS_FOR_ASYNC_IO: &str = ".AsyncWaitOperator.addToWorkQueue";

const IDLE_FRAMES: [&str; 2] = [".TaskMailboxImpl.take", ".LocalBufferPool."];

const PLATFORM: [&str; 9] = [
    "java.",
    "javax.",
    "jdk.",
    "sun.",
    "scala.",
    "org.apache.flink.",
    "org.rocksdb.",
    "org.forstdb.",
    "com.esotericsoftware.",
];

/// `dumps` holds the threads of the process at each look, as Flink writes them.
pub fn summarize(dumps: &[Vec<String>], name: &str) -> ThreadClue {
    let title = format!("\"{name}\" ");
    // Older sources work in a thread of their own, for which the task's own only waits.
    let legacy_title = format!("\"Legacy Source Thread - {name}\" ");
    let mut stacks: Vec<Vec<&str>> = Vec::new();
    for dump in dumps {
        let is_legacy = dump.iter().any(|thread| thread.starts_with(&legacy_title));
        let title = if is_legacy { &legacy_title } else { &title };
        let mut threads = dump.iter().filter(|thread| thread.starts_with(title));
        let Some(thread) = threads.next() else {
            continue;
        };
        if threads.next().is_some() {
            return ThreadClue::Ambiguous;
        }
        let mut stack = frames(thread);
        let state = thread[title.len()..].lines().next().unwrap_or("");
        if state.contains(" BLOCKED") {
            stack.insert(0, BLOCKED);
        }
        stacks.push(stack);
    }
    if stacks.is_empty() {
        return ThreadClue::NotFound;
    }
    let looks = stacks.len();
    let has_any = |stack: &[&str], needles: &[&str]| {
        let mut frames = stack.iter();
        frames.any(|frame| needles.iter().any(|needle| frame.contains(needle)))
    };
    stacks.retain(|stack| !has_any(stack, &IDLE_FRAMES) || has_any(stack, &[WAITS_FOR_ASYNC_IO]));
    let activity_of = |stack: &[&str]| {
        let known = ACTIVITY_FRAMES.iter().find(|(_, f)| has_any(stack, f));
        known.map_or(Activity::Computing, |(activity, _)| *activity)
    };
    let activities = stacks.iter().map(|stack| activity_of(stack));
    let Some((activity, count)) = most_common(activities) else {
        return ThreadClue::Idle { looks };
    };
    let of_activity = stacks.iter().filter(|stack| activity_of(stack) == activity);
    let own = of_activity.filter_map(|stack| {
        let is_own = |frame: &&&str| !PLATFORM.iter().any(|prefix| frame.starts_with(prefix));
        stack.iter().find(is_own).copied()
    });
    ThreadClue::Busy {
        looks,
        activity,
        count,
        frame: most_common(own).map(|(frame, _)| frame.to_owned()),
    }
}

/// `Class.method(File.java:1)`, innermost first, without the module before it.
fn frames(thread: &str) -> Vec<&str> {
    thread
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("at "))
        .map(|frame| {
            let method = frame.find('(').unwrap_or(frame.len());
            // A lambda has a slash in its name, after a `$$`.
            let end = frame.find("$$").map_or(method, |lambda| lambda.min(method));
            frame[..end]
                .rfind('/')
                .map_or(frame, |slash| &frame[slash + 1..])
        })
        .collect()
}

fn most_common<T: Ord + Copy>(items: impl Iterator<Item = T>) -> Option<(T, usize)> {
    let mut counts = std::collections::BTreeMap::new();
    for item in items {
        *counts.entry(item).or_insert(0) += 1;
    }
    counts.into_iter().max_by_key(|(_, count)| *count)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAME: &str = "Enrich (1/2)#0";

    fn thread(frames: &[&str]) -> String {
        let frames: String = frames.iter().map(|f| format!("\tat {f}\n")).collect();
        format!("\"{NAME}\" Id=68 RUNNABLE\n{frames}\n")
    }

    /// The frames below are as Flink 2.3.1 on Java 17 writes them.
    fn idle() -> String {
        thread(&[
            "java.base@17.0.21.1/jdk.internal.misc.Unsafe.park(Native Method)",
            "app//org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailboxImpl.take(TaskMailboxImpl.java:170)",
        ])
    }

    fn calling() -> String {
        thread(&[
            "java.base@17.0.21.1/sun.nio.ch.NioSocketImpl.park(NioSocketImpl.java:186)",
            "java.base@17.0.21.1/java.net.Socket$SocketInputStream.read(Socket.java:1099)",
            "app//com.shop.Enrich.map(Enrich.java:31)",
            "app//org.apache.flink.streaming.runtime.tasks.StreamTask$$Lambda$788/0x000000e0016144a0.runDefaultAction(Unknown Source)",
        ])
    }

    #[test]
    fn names_the_code_that_waits_for_another_system() {
        let other = "\"OutputFlusher for Enrich (1/2)#0\" Id=71 TIMED_WAITING\n".to_owned();
        let dumps = [vec![other, calling()], vec![idle()], vec![calling()]];
        assert_eq!(
            summarize(&dumps, NAME),
            ThreadClue::Busy {
                looks: 3,
                activity: Activity::Network,
                count: 2,
                frame: Some("com.shop.Enrich.map(Enrich.java:31)".into()),
            }
        );
    }

    #[test]
    fn claims_nothing_it_did_not_see() {
        let idle_only = [vec![idle()], vec![idle()]];
        assert_eq!(summarize(&idle_only, NAME), ThreadClue::Idle { looks: 2 });
        assert_eq!(summarize(&[vec![]], NAME), ThreadClue::NotFound);
        let twice = [vec![calling(), idle()]];
        assert_eq!(summarize(&twice, NAME), ThreadClue::Ambiguous);
    }

    #[test]
    fn sees_a_lock_and_the_thread_of_an_older_source() {
        let blocked =
            calling().replace("Id=68 RUNNABLE", "Id=68 BLOCKED on x.Lock@1 owned by \"b\"");
        let ThreadClue::Busy {
            activity, frame, ..
        } = summarize(&[vec![blocked]], NAME)
        else {
            panic!("expected work");
        };
        assert_eq!(activity, Activity::Blocked);
        assert_eq!(
            frame.as_deref(),
            Some("com.shop.Enrich.map(Enrich.java:31)")
        );

        let source = calling().replace("\"Enrich", "\"Legacy Source Thread - Enrich");
        let found = summarize(&[vec![idle(), source]], NAME);
        assert!(matches!(
            found,
            ThreadClue::Busy {
                activity: Activity::Network,
                ..
            }
        ));
    }

    #[test]
    fn a_full_queue_of_async_requests_is_no_idle_task() {
        let full = idle().replace(
            "TaskMailboxImpl.java:170)",
            "TaskMailboxImpl.java:170)\n\tat app//org.apache.flink.streaming.api.operators.async.AsyncWaitOperator.addToWorkQueue(AsyncWaitOperator.java:1)",
        );
        let found = summarize(&[vec![full]], NAME);
        assert!(
            matches!(
                found,
                ThreadClue::Busy {
                    activity: Activity::Network,
                    ..
                }
            ),
            "{found:?}"
        );
    }

    #[test]
    fn work_inside_flink_has_no_code_of_the_job_to_name() {
        let reading = thread(&[
            "app//org.apache.flink.core.memory.MemorySegment.get(MemorySegment.java:1341)",
            "app//org.apache.flink.streaming.runtime.tasks.StreamTask$$Lambda$788/0x000000e0016144a0.runDefaultAction(Unknown Source)",
        ]);
        let ThreadClue::Busy {
            activity, frame, ..
        } = summarize(&[vec![reading]], NAME)
        else {
            panic!("expected work");
        };
        assert_eq!((activity, frame), (Activity::Computing, None));
    }
}
