//! Earlier attempts of a vertex's subtasks, one for each time a subtask was restarted.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::vertex::{Subtask, VertexSubtasks};
use super::{Client, is_not_found};

/// Flink keeps `jobmanager.execution.attempts-history-size` of them per subtask, 16 by
/// default.
const KEPT_BY_FLINK: u32 = 16;

/// Each one is a request of its own, so a wide vertex shows only its latest.
const MOST_AT_ONCE: usize = 32;

/// Attempts that have ended, which nothing changes any more. An attempt Flink no longer
/// has is remembered as well: Flink 2.0 logs an error each time it is asked for one.
#[derive(Default)]
pub struct AttemptCache {
    vertex: String,
    attempts: BTreeMap<(u32, u32), Option<Arc<Subtask>>>,
}

/// Earlier attempts, latest first.
#[derive(Debug, Default)]
pub struct EarlierAttempts {
    pub shown: Vec<Arc<Subtask>>,
    /// How many there were; the oldest are not asked for, or Flink no longer has them.
    pub total: u32,
}

/// Speculative execution can leave an earlier attempt running next to a later one.
fn has_ended(attempt: &Subtask) -> bool {
    matches!(attempt.status.as_str(), "FINISHED" | "CANCELED" | "FAILED")
}

impl AttemptCache {
    /// Starts over for another vertex, and when the attempt numbers did: a JobManager that
    /// recovers a job under the same id counts from 0 again.
    fn prepare(&mut self, vertex: &str, current: &[Subtask]) {
        let started_over = current.iter().any(|subtask| {
            let from = (subtask.subtask, subtask.attempt);
            let to = (subtask.subtask, u32::MAX);
            self.attempts.range(from..=to).next().is_some()
        });
        if self.vertex != vertex || started_over {
            *self = Self {
                vertex: vertex.to_owned(),
                ..Self::default()
            };
        }
    }
}

/// Subtask and attempt numbers, the latest attempts of all subtasks first.
fn earlier(current: &[Subtask]) -> Vec<(u32, u32)> {
    let before = |back: u32| {
        current.iter().filter_map(move |subtask| {
            let attempt = subtask.attempt.checked_sub(back)?;
            Some((subtask.subtask, attempt))
        })
    };
    let all = (1..=KEPT_BY_FLINK).flat_map(before);
    all.take(MOST_AT_ONCE).collect()
}

impl Client {
    /// `vertex` is the path of the vertex.
    pub(super) fn earlier_attempts(
        &self,
        vertex: &str,
        cache: &mut AttemptCache,
    ) -> anyhow::Result<EarlierAttempts> {
        let current: VertexSubtasks = self.get(vertex)?;
        cache.prepare(vertex, &current.subtasks);
        let mut attempts = Vec::new();
        // Flink drops the oldest first, so it has none before one it no longer has.
        let mut exhausted = BTreeSet::new();
        for (subtask, attempt) in earlier(&current.subtasks) {
            if exhausted.contains(&subtask) {
                continue;
            }
            let known = cache.attempts.get(&(subtask, attempt)).cloned();
            let found = match known {
                Some(found) => found,
                None => {
                    let path = format!("{vertex}/subtasks/{subtask}/attempts/{attempt}");
                    let found = match self.get::<Subtask>(&path) {
                        Ok(found) => Some(Arc::new(found)),
                        Err(e) if is_not_found(&e) => None,
                        Err(e) => return Err(e),
                    };
                    if found.as_deref().is_none_or(has_ended) {
                        cache.attempts.insert((subtask, attempt), found.clone());
                    }
                    found
                }
            };
            if found.is_none() {
                exhausted.insert(subtask);
            }
            attempts.extend(found);
        }
        attempts.sort_by_key(|attempt| std::cmp::Reverse(attempt.start_time));
        Ok(EarlierAttempts {
            shown: attempts,
            total: current.subtasks.iter().map(|s| s.attempt).sum(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::serve;

    fn subtask(subtask: u32, attempt: u32) -> Subtask {
        Subtask {
            subtask,
            attempt,
            ..Subtask::default()
        }
    }

    #[test]
    fn asks_for_the_latest_attempts_of_every_subtask_first() {
        assert_eq!(
            earlier(&[subtask(0, 2), subtask(1, 0), subtask(2, 1)]),
            [(0, 1), (2, 0), (0, 0)]
        );
        assert_eq!(earlier(&[subtask(0, 500)]).len(), 16);
        let wide: Vec<Subtask> = (0..100).map(|n| subtask(n, 3)).collect();
        assert_eq!(earlier(&wide).len(), MOST_AT_ONCE);
        assert!(earlier(&[]).is_empty());
    }

    #[test]
    fn asks_only_once_for_an_attempt_whether_flink_has_it_or_not() {
        const VERTEX: &str = r#"{"subtasks":[{"subtask":0,"attempt":3}]}"#;
        let first = serve(&[
            ("/v", VERTEX),
            (
                "/v/subtasks/0/attempts/1",
                r#"{"subtask":0,"attempt":1,"status":"FAILED","start-time":10,"start_time":10}"#,
            ),
            (
                "/v/subtasks/0/attempts/2",
                r#"{"subtask":0,"attempt":2,"status":"FAILED","start-time":20,"start_time":20}"#,
            ),
        ]);
        let mut cache = AttemptCache::default();
        let numbers = |earlier: EarlierAttempts| -> Vec<u32> {
            assert_eq!(earlier.total, 3);
            earlier
                .shown
                .iter()
                .map(|attempt| attempt.attempt)
                .collect()
        };
        let loaded = first.earlier_attempts("/v", &mut cache).unwrap();
        assert_eq!(numbers(loaded), [2, 1]);
        assert_eq!(cache.attempts.len(), 3);

        // Would now find attempt 0, and no longer the others.
        let later = serve(&[
            ("/v", VERTEX),
            ("/v/subtasks/0/attempts/0", r#"{"attempt":0}"#),
        ]);
        let loaded = later.earlier_attempts("/v", &mut cache).unwrap();
        assert_eq!(numbers(loaded), [2, 1]);
    }

    #[test]
    fn does_not_ask_for_what_is_older_than_a_dropped_attempt() {
        let client = serve(&[("/v", r#"{"subtasks":[{"subtask":0,"attempt":9}]}"#)]);
        let mut cache = AttemptCache::default();
        client.earlier_attempts("/v", &mut cache).unwrap();
        assert_eq!(cache.attempts.keys().collect::<Vec<_>>(), [&(0, 8)]);
    }

    #[test]
    fn asks_again_for_an_attempt_that_was_still_running() {
        const VERTEX: &str = r#"{"subtasks":[{"subtask":0,"attempt":1}]}"#;
        let status = |attempt: &'static str, cache: &mut AttemptCache| {
            let bodies = Box::leak(Box::new([
                ("/v", VERTEX),
                ("/v/subtasks/0/attempts/0", attempt),
            ]));
            let loaded = serve(bodies).earlier_attempts("/v", cache).unwrap();
            loaded.shown[0].status.clone()
        };
        let mut cache = AttemptCache::default();

        assert_eq!(status(r#"{"status":"RUNNING"}"#, &mut cache), "RUNNING");
        assert_eq!(status(r#"{"status":"CANCELED"}"#, &mut cache), "CANCELED");
        assert_eq!(status(r#"{"status":"RUNNING"}"#, &mut cache), "CANCELED");
    }

    #[test]
    fn forgets_attempts_of_another_vertex_and_of_a_job_that_started_over() {
        let mut cache = AttemptCache::default();
        cache.prepare("/v", &[subtask(0, 5)]);
        cache.attempts.insert((0, 4), None);
        cache.prepare("/v", &[subtask(0, 6)]);
        assert_eq!(cache.attempts.len(), 1);

        cache.prepare("/v", &[subtask(0, 1)]);
        assert!(cache.attempts.is_empty());

        cache.attempts.insert((0, 0), None);
        cache.prepare("/w", &[subtask(0, 1)]);
        assert!(cache.attempts.is_empty());
    }
}
