//! One checkpoint in detail: per operator, and per subtask of an operator.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::anyhow;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::{CheckpointEntry, Client, JobDetail, Vertex, is_not_found};

/// What one vertex contributed to a checkpoint.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointOperator {
    pub checkpointed_size: i64,
    pub state_size: i64,
    /// -1 until a subtask has acknowledged.
    pub end_to_end_duration: i64,
    pub processed_data: i64,
    pub persisted_data: i64,
    pub num_subtasks: u32,
    pub num_acknowledged_subtasks: u32,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointSubtask {
    pub index: u32,
    /// `pending_or_failed` until the subtask has acknowledged; Flink then leaves out all
    /// that follows.
    pub status: String,
    pub end_to_end_duration: i64,
    pub start_delay: i64,
    pub checkpointed_size: i64,
    pub checkpoint: CheckpointPhases,
    pub alignment: CheckpointAlignment,
    pub unaligned_checkpoint: bool,
    pub aborted: bool,
}

impl CheckpointSubtask {
    pub fn is_acknowledged(&self) -> bool {
        self.status == "completed"
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointPhases {
    pub sync: i64,
    #[serde(rename = "async")]
    pub asynchronous: i64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointAlignment {
    pub duration: i64,
    /// In-flight data an unaligned checkpoint stored.
    pub persisted: i64,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct CheckpointSubtasks {
    pub subtasks: Vec<CheckpointSubtask>,
}

impl CheckpointEntry {
    pub fn is_finished(&self) -> bool {
        self.status != "IN_PROGRESS"
    }

    /// With the vertex and its number, in the order data flows; Flink sends them unordered.
    pub fn operators<'a>(
        &'a self,
        detail: &'a JobDetail,
    ) -> impl Iterator<Item = (usize, &'a Vertex, &'a CheckpointOperator)> {
        (1..)
            .zip(&detail.vertices)
            .filter_map(|(number, vertex)| Some((number, vertex, self.tasks.get(&vertex.id)?)))
    }
}

/// The checkpoint open on screen. Flink drops one from its history after
/// `web.checkpoints.history` newer ones, which can be within a minute, so what was read of
/// a finished checkpoint is kept for as long as it is open.
#[derive(Default)]
pub struct OpenCheckpoint {
    jid: String,
    id: u64,
    finished: Option<Arc<CheckpointEntry>>,
    subtasks: BTreeMap<String, Arc<CheckpointSubtasks>>,
}

impl OpenCheckpoint {
    fn switch_to(&mut self, jid: &str, id: u64) {
        if self.jid != jid || self.id != id {
            *self = Self {
                jid: jid.to_owned(),
                id,
                ..Self::default()
            };
        }
    }

    /// Nothing changes a completed checkpoint. To a failed one Flink still adds the
    /// reports of subtasks that come late.
    fn is_final(&self) -> bool {
        self.finished
            .as_ref()
            .is_some_and(|entry| entry.status == "COMPLETED")
    }
}

impl Client {
    pub(super) fn checkpoint_details(
        &self,
        jid: &str,
        id: u64,
        open: &mut OpenCheckpoint,
    ) -> anyhow::Result<Arc<CheckpointEntry>> {
        open.switch_to(jid, id);
        let kept = open.finished.clone();
        if let Some(entry) = kept.clone().filter(|_| open.is_final()) {
            return Ok(entry);
        }
        let details: Arc<CheckpointEntry> =
            self.read_or_keep(&format!("/jobs/{jid}/checkpoints/details/{id}"), id, kept)?;
        if details.is_finished() {
            open.finished = Some(details.clone());
        }
        Ok(details)
    }

    pub(super) fn checkpoint_subtasks(
        &self,
        jid: &str,
        id: u64,
        vertex_id: &str,
        open: &mut OpenCheckpoint,
    ) -> anyhow::Result<Arc<CheckpointSubtasks>> {
        open.switch_to(jid, id);
        let kept = open.subtasks.get(vertex_id).cloned();
        if let Some(subtasks) = kept.clone().filter(|_| open.is_final()) {
            return Ok(subtasks);
        }
        let path = format!("/jobs/{jid}/checkpoints/details/{id}/subtasks/{vertex_id}");
        let subtasks: Arc<CheckpointSubtasks> = self.read_or_keep(&path, id, kept)?;
        if open.finished.is_some() {
            open.subtasks.insert(vertex_id.to_owned(), subtasks.clone());
        }
        Ok(subtasks)
    }

    /// Falls back to what was read before once Flink has dropped the checkpoint.
    fn read_or_keep<T: DeserializeOwned>(
        &self,
        path: &str,
        id: u64,
        kept: Option<Arc<T>>,
    ) -> anyhow::Result<Arc<T>> {
        match (self.get(path).map(Arc::new), kept) {
            (Err(e), Some(kept)) if is_not_found(&e) => Ok(kept),
            (Err(e), _) => Err(explain_missing(e, id)),
            (read, _) => read,
        }
    }
}

fn explain_missing(error: anyhow::Error, id: u64) -> anyhow::Error {
    if is_not_found(&error) {
        anyhow!(
            "Flink no longer keeps checkpoint #{id}; web.checkpoints.history sets how many it keeps"
        )
    } else {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::serve;

    const DETAILS: &str = r#"{"id":7,"status":"FAILED","savepointFormat":null,"state_size":10,
        "num_subtasks":4,"num_acknowledged_subtasks":2,"failure_message":"expired",
        "tasks":{"sink":{"end_to_end_duration":-1,"num_subtasks":2,"num_acknowledged_subtasks":0},
                 "src":{"end_to_end_duration":952,"num_subtasks":2,"num_acknowledged_subtasks":2}}}"#;

    #[test]
    fn lists_operators_in_the_order_data_flows() {
        let entry: CheckpointEntry = serde_json::from_str(DETAILS).unwrap();
        let vertex = |id: &str| Vertex {
            id: id.into(),
            ..Vertex::default()
        };
        let detail = JobDetail {
            vertices: vec![vertex("src"), vertex("finished"), vertex("sink")],
            ..JobDetail::default()
        };

        let rows: Vec<_> = entry
            .operators(&detail)
            .map(|(number, vertex, op)| (number, vertex.id.as_str(), op.num_acknowledged_subtasks))
            .collect();

        assert_eq!(rows, [(1, "src", 2), (3, "sink", 0)]);
        assert!(entry.is_finished());
    }

    #[test]
    fn parses_acknowledged_and_pending_subtasks() {
        let body = r#"{"subtasks":[
            {"className":"completed","index":0,"ack_timestamp":1,"end_to_end_duration":451,
             "checkpointed_size":5,"checkpoint":{"sync":1,"async":9},
             "alignment":{"buffered":0,"processed":0,"persisted":3,"duration":4},
             "start_delay":447,"unaligned_checkpoint":true,"aborted":false,"status":"completed"},
            {"className":"pending","index":1,"status":"pending_or_failed"}]}"#;

        let subtasks = serde_json::from_str::<CheckpointSubtasks>(body)
            .unwrap()
            .subtasks;

        assert!(subtasks[0].is_acknowledged() && !subtasks[1].is_acknowledged());
        assert_eq!(subtasks[0].checkpoint.asynchronous, 9);
        assert_eq!(subtasks[0].alignment.persisted, 3);
    }

    #[test]
    fn keeps_a_finished_checkpoint_after_flink_dropped_it() {
        let flink = serve(&[
            ("/jobs/j/checkpoints/details/7", DETAILS),
            (
                "/jobs/j/checkpoints/details/7/subtasks/src",
                r#"{"subtasks":[{"index":0}]}"#,
            ),
        ]);
        let mut open = OpenCheckpoint::default();
        flink.checkpoint_details("j", 7, &mut open).unwrap();
        flink.checkpoint_subtasks("j", 7, "src", &mut open).unwrap();

        let dropped = serve(&[]);
        assert!(dropped.checkpoint_details("j", 7, &mut open).is_ok());
        assert!(
            dropped
                .checkpoint_subtasks("j", 7, "src", &mut open)
                .is_ok()
        );
        assert!(dropped.checkpoint_details("j", 8, &mut open).is_err());
        assert!(
            dropped.checkpoint_details("j", 7, &mut open).is_err(),
            "only the open one is kept"
        );
    }

    #[test]
    fn reads_a_failed_checkpoint_again_for_late_reports() {
        const PATH: &str = "/jobs/j/checkpoints/details/7";
        const LATE: &str = r#"{"id":7,"status":"FAILED","num_acknowledged_subtasks":3}"#;
        let mut open = OpenCheckpoint::default();
        let acked = |client: Client, open: &mut OpenCheckpoint| {
            let details = client.checkpoint_details("j", 7, open).unwrap();
            details.num_acknowledged_subtasks
        };

        assert_eq!(acked(serve(&[(PATH, DETAILS)]), &mut open), 2);
        assert_eq!(acked(serve(&[(PATH, LATE)]), &mut open), 3);
        assert_eq!(acked(serve(&[]), &mut open), 3, "dropped by Flink");
    }

    #[test]
    fn reads_a_checkpoint_in_progress_again() {
        let running = serve(&[(
            "/jobs/j/checkpoints/details/7",
            r#"{"status":"IN_PROGRESS"}"#,
        )]);
        let mut open = OpenCheckpoint::default();
        running.checkpoint_details("j", 7, &mut open).unwrap();

        let done = serve(&[("/jobs/j/checkpoints/details/7", DETAILS)]);
        let details = done.checkpoint_details("j", 7, &mut open).unwrap();
        assert_eq!(details.status, "FAILED");
    }
}
