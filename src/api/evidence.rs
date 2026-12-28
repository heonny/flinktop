//! What an investigation reads: whole logs with their progress, and threads.

use std::io;

use anyhow::Context;
use serde::Deserialize;

use super::nodes::{Node, TEXT_TAIL_BYTES, printable, read_tail};
use super::{Client, encode_segment};

/// The subtask that has worked the most so far.
#[derive(Debug, PartialEq)]
pub struct BusiestSubtask {
    pub taskmanager: String,
    /// Flink names a task's thread after the task.
    pub thread: String,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Vertex {
    name: String,
    parallelism: u32,
    subtasks: Vec<Subtask>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
struct Subtask {
    subtask: u32,
    attempt: u32,
    status: String,
    duration: i64,
    taskmanager_id: String,
    metrics: Metrics,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
struct Metrics {
    /// The string "NaN" where Flink cannot measure it.
    accumulated_busy_time: serde_json::Value,
}

impl Client {
    /// `on_progress` gets the bytes read and, if Flink told it, the size. Its error ends the
    /// reading. Of a large file only the end is returned.
    pub fn read_log(
        &self,
        node: &Node,
        mut on_progress: impl FnMut(u64, Option<u64>) -> io::Result<()>,
    ) -> anyhow::Result<String> {
        let url = format!("{}{}/log", self.base_url, node.path());
        let mut response = self
            .agent
            .get(&url)
            .call()
            .with_context(|| format!("GET {}", super::without_credentials(&url)))?;
        let size = response.body().content_length();
        on_progress(0, size)?;
        let reader = response.body_mut().as_reader();
        let (tail, _) = read_tail(reader, TEXT_TAIL_BYTES, |read| on_progress(read, size))?;
        Ok(printable(&String::from_utf8_lossy(&tail)))
    }

    pub fn busiest_subtask(
        &self,
        jid: &str,
        vertex: &str,
    ) -> anyhow::Result<Option<BusiestSubtask>> {
        let path = format!("/jobs/{jid}/vertices/{}", encode_segment(vertex));
        Ok(self.get::<Vertex>(&path)?.busiest())
    }
}

impl Vertex {
    fn busiest(self) -> Option<BusiestSubtask> {
        let share = |subtask: &Subtask| {
            let busy = subtask.metrics.accumulated_busy_time.as_f64();
            busy.unwrap_or(0.0) / subtask.duration.max(1) as f64
        };
        let running = self.subtasks.iter().filter(|s| s.status == "RUNNING");
        let busiest = running.max_by(|a, b| share(a).total_cmp(&share(b)))?;
        Some(BusiestSubtask {
            taskmanager: busiest.taskmanager_id.clone(),
            thread: format!(
                "{} ({}/{})#{}",
                self.name,
                busiest.subtask + 1,
                self.parallelism,
                busiest.attempt
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::serve;

    #[test]
    fn names_the_thread_of_the_subtask_that_works_the_most() {
        let client = serve(&[(
            "/jobs/j/vertices/v",
            r#"{"name":"Map","parallelism":3,"subtasks":[
                {"subtask":0,"attempt":2,"status":"RUNNING","duration":100,"taskmanager-id":"a",
                 "metrics":{"accumulated-busy-time":"NaN"}},
                {"subtask":1,"attempt":2,"status":"RUNNING","duration":100,"taskmanager-id":"b",
                 "metrics":{"accumulated-busy-time":90.0}},
                {"subtask":2,"attempt":2,"status":"FAILED","duration":100,"taskmanager-id":"c",
                 "metrics":{"accumulated-busy-time":99.0}}]}"#,
        )]);
        let expected = BusiestSubtask {
            taskmanager: "b".into(),
            thread: "Map (2/3)#2".into(),
        };
        assert_eq!(client.busiest_subtask("j", "v").unwrap(), Some(expected));
    }

    #[test]
    fn tells_how_much_of_a_log_was_read_and_stops_when_told_to() {
        let client = serve(&[("/jobmanager/log", "one\ntwo\n")]);
        let mut seen = Vec::new();
        let read = client.read_log(&Node::JobManager, |read, size| {
            seen.push((read, size));
            Ok(())
        });
        assert_eq!(read.unwrap(), "one\ntwo\n");
        assert_eq!(seen, [(0, Some(8)), (8, Some(8))]);

        let stop = |_, _| Err(io::Error::other("stopped"));
        assert!(client.read_log(&Node::JobManager, stop).is_err());
    }
}
