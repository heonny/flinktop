//! Flink options an advice names, each with the value it has now.

use crate::Lang;
use crate::api::{CheckpointConfig, ClusterConfig, TaskManager};
use crate::ui::{format_bytes, format_millis};

const STATE_BACKEND: &str = "state.backend.type";
/// Flink still reads the name this option had before.
const OLD_STATE_BACKEND: &str = "state.backend";

pub struct Setting {
    /// `None` for advice that no Flink option covers.
    option: Option<&'static str>,
    note: String,
}

pub fn option(name: &'static str, note: impl Into<String>) -> Setting {
    Setting {
        option: Some(name),
        note: note.into(),
    }
}

pub fn note(text: &str) -> Setting {
    Setting {
        option: None,
        note: text.to_owned(),
    }
}

/// Where current values come from. What Flink reports as in effect for the job or the
/// TaskManagers is preferred over the cluster's configuration, which a job or a
/// TaskManager's own file can override.
#[derive(Clone, Copy)]
pub struct Current<'a> {
    /// `None` when it could not be read or has not been read yet.
    pub cluster: Option<&'a ClusterConfig>,
    pub job: Option<&'a CheckpointConfig>,
    pub taskmanagers: &'a [TaskManager],
}

impl Setting {
    #[cfg(test)]
    pub fn is_for(&self, option: &str) -> bool {
        self.option == Some(option)
    }

    /// Whether what the advice suggests is already in effect. Only the state backend is
    /// suggested as a fixed choice whatever it is now; the rest is about raising a value,
    /// or suggested only while it is off.
    pub fn is_applied(&self, current: Current) -> bool {
        self.option == Some(STATE_BACKEND)
            && current
                .job_value(STATE_BACKEND)
                .or_else(|| current.configured(STATE_BACKEND)?.cloned())
                .is_some_and(|backend| keeps_state_on_disk(&backend))
    }

    pub fn text(&self, current: Current, lang: Lang) -> String {
        let Some(name) = self.option else {
            return self.note.clone();
        };
        let value = current.describe(name, lang);
        if self.note.is_empty() {
            format!("{name} [{value}]")
        } else {
            format!("{name} [{value}]: {}", self.note)
        }
    }
}

impl Current<'_> {
    fn describe(&self, option: &str, lang: Lang) -> String {
        if let Some(value) = self.job_value(option).or_else(|| self.node_value(option)) {
            return match lang {
                Lang::En => format!("now {value}"),
                Lang::Ko => format!("현재 {value}"),
            };
        }
        let configured = match self.configured(option) {
            Some(Some(value)) => match lang {
                Lang::En => format!("cluster config {}", readable(value)),
                Lang::Ko => format!("클러스터 설정 {}", readable(value)),
            },
            Some(None) => match lang {
                Lang::En => "not in cluster config".to_owned(),
                Lang::Ko => "클러스터 설정에 없음".to_owned(),
            },
            None => match lang {
                Lang::En => "current value unknown".to_owned(),
                Lang::Ko => "현재 값을 읽지 못함".to_owned(),
            },
        };
        match self.size_of_part(option) {
            Some(size) => match lang {
                Lang::En => format!("{configured}, size now {size}"),
                Lang::Ko => format!("{configured}, 현재 크기 {size}"),
            },
            None => configured,
        }
    }

    /// `None` while the configuration is unknown, `Some(None)` where it leaves the option out.
    fn configured(&self, option: &str) -> Option<Option<&String>> {
        let options = self.cluster?.options.as_ref()?;
        let old = || (option == STATE_BACKEND).then(|| options.get(OLD_STATE_BACKEND))?;
        Some(options.get(option).or_else(old))
    }

    fn job_value(&self, option: &str) -> Option<String> {
        let job = self.job?;
        match option {
            STATE_BACKEND => Some(job.state_backend.clone()).filter(|backend| !backend.is_empty()),
            _ if !job.has_interval() => None,
            "execution.checkpointing.interval" => Some(format_millis(job.interval)),
            "execution.checkpointing.timeout" => Some(format_millis(job.timeout)),
            "execution.checkpointing.min-pause" => Some(format_millis(job.min_pause)),
            "execution.checkpointing.unaligned.enabled" => {
                Some(job.unaligned_checkpoints.to_string())
            }
            "execution.checkpointing.tolerable-failed-checkpoints" => {
                Some(job.tolerable_failed_checkpoints.to_string())
            }
            _ => None,
        }
    }

    fn node_value(&self, option: &str) -> Option<String> {
        match option {
            "taskmanager.memory.task.heap.size" => {
                self.size(|tm| tm.memory_configuration.task_heap)
            }
            "taskmanager.memory.task.off-heap.size" => {
                self.size(|tm| tm.memory_configuration.task_off_heap)
            }
            "taskmanager.memory.process.size" => {
                self.size(|tm| tm.memory_configuration.total_process_memory)
            }
            "taskmanager.memory.jvm-metaspace.size" => {
                self.size(|tm| tm.memory_configuration.jvm_metaspace)
            }
            "taskmanager.numberOfTaskSlots" => {
                self.across_taskmanagers(|tm| tm.slots_number, |slots| slots.to_string())
            }
            _ => None,
        }
    }

    /// The part a fraction is for. Its size can come from elsewhere, such as an explicit
    /// size or a limit, so it is shown next to the fraction and not as its result.
    fn size_of_part(&self, option: &str) -> Option<String> {
        match option {
            "taskmanager.memory.managed.fraction" => {
                self.size(|tm| tm.memory_configuration.managed_memory)
            }
            "taskmanager.memory.network.fraction" => {
                self.size(|tm| tm.memory_configuration.network_memory)
            }
            "taskmanager.memory.jvm-overhead.fraction" => {
                self.size(|tm| tm.memory_configuration.jvm_overhead)
            }
            _ => None,
        }
    }

    fn size(&self, of: impl Fn(&TaskManager) -> i64) -> Option<String> {
        self.across_taskmanagers(of, format_bytes)
    }

    /// One value when all TaskManagers agree, otherwise the lowest and the highest.
    fn across_taskmanagers(
        &self,
        of: impl Fn(&TaskManager) -> i64,
        format: impl Fn(i64) -> String,
    ) -> Option<String> {
        let values = || self.taskmanagers.iter().map(&of);
        let (min, max) = (values().min()?, values().max()?);
        // Flink reports a negative size for a part it does not know.
        if min < 0 {
            None
        } else if min == max {
            Some(format(min))
        } else {
            Some(format!("{}..{}", format(min), format(max)))
        }
    }
}

/// Takes both the option's value, such as `rocksdb`, and the class name Flink reports for a
/// job, such as `EmbeddedRocksDBStateBackend`.
fn keeps_state_on_disk(backend: &str) -> bool {
    let backend = backend.to_lowercase();
    backend.contains("rocksdb") || backend.contains("forst")
}

/// Flink writes sizes it computed itself in plain bytes, such as `1073741824b`.
fn readable(value: &str) -> String {
    value
        .strip_suffix('b')
        .and_then(|bytes| bytes.parse().ok())
        .map_or_else(|| value.to_owned(), format_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::MemoryConfiguration;

    const MB: i64 = 1024 * 1024;

    fn taskmanager(task_heap: i64) -> TaskManager {
        TaskManager {
            memory_configuration: MemoryConfiguration {
                task_heap,
                managed_memory: 512 * MB,
                total_process_memory: -1,
                ..MemoryConfiguration::default()
            },
            ..TaskManager::default()
        }
    }

    fn text(name: &'static str, current: Current) -> String {
        option(name, "").text(current, Lang::En)
    }

    #[test]
    fn prefers_what_is_in_effect_over_the_cluster_configuration() {
        let cluster = ClusterConfig::new([
            ("execution.checkpointing.interval", "1 min"),
            ("taskmanager.memory.task.heap.size", "100m"),
            ("taskmanager.memory.process.size", "1728m"),
            ("jobmanager.memory.heap.size", "1073741824b"),
            ("taskmanager.memory.managed.fraction", "0.4"),
        ]);
        let job = CheckpointConfig {
            interval: 10_000,
            state_backend: "HashMapStateBackend".into(),
            ..CheckpointConfig::default()
        };
        let taskmanagers = [taskmanager(384 * MB)];
        let current = Current {
            cluster: Some(&cluster),
            job: Some(&job),
            taskmanagers: &taskmanagers,
        };

        for (name, value) in [
            ("execution.checkpointing.interval", "now 10.0s"),
            ("state.backend.type", "now HashMapStateBackend"),
            ("taskmanager.memory.task.heap.size", "now 384.0 MB"),
            ("taskmanager.memory.process.size", "cluster config 1728m"),
            ("jobmanager.memory.heap.size", "cluster config 1.0 GB"),
            (
                "taskmanager.memory.managed.fraction",
                "cluster config 0.4, size now 512.0 MB",
            ),
            ("heartbeat.timeout", "not in cluster config"),
        ] {
            assert_eq!(text(name, current), format!("{name} [{value}]"));
        }
    }

    #[test]
    fn a_disk_backend_is_applied_once_the_job_or_else_the_cluster_uses_one() {
        let is_applied = |job: Option<&str>, cluster: Option<&str>| {
            let job = job.map(|backend| CheckpointConfig {
                state_backend: backend.into(),
                ..CheckpointConfig::default()
            });
            let cluster = ClusterConfig::new(cluster.map(|backend| (STATE_BACKEND, backend)));
            let current = Current {
                cluster: Some(&cluster),
                job: job.as_ref(),
                taskmanagers: &[],
            };
            assert!(!option("heartbeat.timeout", "").is_applied(current));
            option(STATE_BACKEND, "").is_applied(current)
        };

        assert!(is_applied(Some("EmbeddedRocksDBStateBackend"), None));
        assert!(is_applied(Some("ForStStateBackend"), None));
        assert!(is_applied(None, Some("rocksdb")));
        assert!(!is_applied(Some("HashMapStateBackend"), Some("rocksdb")));
        assert!(!is_applied(None, Some("hashmap")));
        assert!(
            !is_applied(None, None),
            "unknown, so still worth suggesting"
        );
    }

    #[test]
    fn a_state_backend_set_by_its_old_name_counts() {
        let cluster = ClusterConfig::new([(OLD_STATE_BACKEND, "rocksdb")]);
        let current = Current {
            cluster: Some(&cluster),
            job: None,
            taskmanagers: &[],
        };

        assert!(option(STATE_BACKEND, "").is_applied(current));
        assert_eq!(
            text(STATE_BACKEND, current),
            "state.backend.type [cluster config rocksdb]"
        );
    }

    #[test]
    fn an_unread_configuration_is_unknown_rather_than_unset() {
        let current = Current {
            cluster: None,
            job: None,
            taskmanagers: &[],
        };

        assert_eq!(
            option("heartbeat.timeout", "note").text(current, Lang::En),
            "heartbeat.timeout [current value unknown]: note"
        );
        assert_eq!(note("no option").text(current, Lang::Ko), "no option");
    }

    #[test]
    fn values_of_a_job_without_checkpointing_do_not_count() {
        let cluster = ClusterConfig::new([]);
        let job = CheckpointConfig {
            interval: i64::MAX,
            timeout: 600_000,
            ..CheckpointConfig::default()
        };
        let current = Current {
            cluster: Some(&cluster),
            job: Some(&job),
            taskmanagers: &[],
        };

        let timeout = text("execution.checkpointing.timeout", current);
        assert!(timeout.contains("not in cluster config"), "{timeout}");
    }

    #[test]
    fn shows_a_range_when_taskmanagers_differ() {
        let taskmanagers = [taskmanager(384 * MB), taskmanager(1024 * MB)];
        let current = Current {
            cluster: None,
            job: None,
            taskmanagers: &taskmanagers,
        };

        assert_eq!(
            text("taskmanager.memory.task.heap.size", current),
            "taskmanager.memory.task.heap.size [now 384.0 MB..1.0 GB]"
        );
    }
}
