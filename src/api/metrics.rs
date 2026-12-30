//! Metrics of a vertex, chosen by a filter on their names.

use super::{AggregatedMetric, Client, encode_segment};

/// Which metrics of a vertex to show.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum MetricChoice {
    #[default]
    Usual,
    /// Those that the job registers itself.
    Custom,
    /// Those with this text in their name.
    Named(String),
}

/// Shown as the usual ones, in this order.
const DEFAULT_METRICS: [&str; 10] = [
    "numRecordsInPerSecond",
    "numRecordsOutPerSecond",
    "numBytesInPerSecond",
    "numBytesOutPerSecond",
    "busyTimeMsPerSecond",
    "backPressuredTimeMsPerSecond",
    "idleTimeMsPerSecond",
    "Shuffle.Netty.Input.Buffers.inPoolUsage",
    "Shuffle.Netty.Output.Buffers.outPoolUsage",
    "mailboxQueueSize",
];

/// How far a source is behind; the names start with the operator's.
const PENDING_RECORDS: &str = ".pendingRecords";

/// What Flink names the metrics of an operator, without a `PerSecond` at the end: from its
/// `MetricNames`, and from its window, CEP and SQL operators.
const FLINKS_NAMES: [&str; 49] = [
    "alreadyCommittedCommittables",
    "accumulatedActiveTimeMs",
    "accumulatedIdleTimeMs",
    "accumulatedPausedTimeMs",
    "activeTimeMs",
    "bundleRatio",
    "bundleSize",
    "currentEmitEventTimeLag",
    "currentFetchEventTimeLag",
    "currentOutputWatermark",
    "currentSendTime",
    "currentWatermark",
    "failedCommittables",
    "hitCount",
    "idleTimeMs",
    "lateRecordsDroppedRate",
    "latestLoadTime",
    "leftLateRecordsDroppedRate",
    "leftNumLateRecordsDropped",
    "loadCount",
    "missCount",
    "numBytesIn",
    "numBytesOut",
    "numBytesSend",
    "numCachedBytes",
    "numCachedRecords",
    "numFiredTimers",
    "numLateRecordsDropped",
    "numLoadFailures",
    "numRecordsIn",
    "numRecordsInErrors",
    "numRecordsOut",
    "numRecordsOutErrors",
    "numRecordsSend",
    "numRecordsSendErrors",
    "numSplitsProcessed",
    "pausedTimeMs",
    "pendingBytes",
    "pendingCommittables",
    "pendingRecords",
    "retriedCommittables",
    "rightLateRecordsDroppedRate",
    "rightNumLateRecordsDropped",
    "sourceIdleTime",
    "successfulCommittables",
    "totalCommittables",
    "watermarkAlignmentDrift",
    "watermarkLag",
    "watermarkLatency",
];

/// Groups below an operator that Flink, its Kafka connector and its state backends fill.
const FLINKS_GROUPS: [&str; 9] = [
    "KafkaConsumer",
    "KafkaProducer",
    "KafkaSourceReader",
    "asyncProcessing",
    "asyncStateProcessing",
    "forst",
    "rocksdb",
    "topn",
    "watermark",
];

/// Words in the names of shares, times, positions and statistics, which mean nothing when added
/// up. `rate` is here since a job's own `hitRate` is a share, although Kafka's rates are not.
const NOT_ADDITIVE: [&str; 28] = [
    "age",
    "ago",
    "average",
    "avg",
    "capacity",
    "debloated",
    "delay",
    "drift",
    "duration",
    "id",
    "is",
    "lag",
    "latency",
    "max",
    "mean",
    "median",
    "min",
    "offset",
    "percent",
    "rate",
    "ratio",
    "stddev",
    "time",
    "timestamp",
    "usage",
    "utilization",
    "version",
    "watermark",
];

/// Words in the names of what is there right now, unlike a count of all that has been.
const CURRENT: [&str; 15] = [
    "active", "backlog", "blocking", "buffered", "cached", "current", "flight", "length", "open",
    "pending", "per", "queue", "running", "size", "used",
];

/// A vertex can have hundreds.
const MOST_AT_ONCE: usize = 30;

/// The names go into the URL. Flink answers 404 when the first line of a request is longer
/// than 4096 bytes (seen on 2.3.1), and the path takes some of that.
const LONGEST_QUERY: usize = 3500;

/// The names that fit into one request, encoded and joined, and how many they are.
fn query(names: &[&str]) -> (String, usize) {
    let mut query = String::new();
    let mut count = 0;
    for name in names.iter().take(MOST_AT_ONCE) {
        let name = encode_segment(name);
        if query.len() + 1 + name.len() > LONGEST_QUERY {
            break;
        }
        if count > 0 {
            query.push(',');
        }
        query.push_str(&name);
        count += 1;
    }
    (query, count)
}

#[derive(Debug, Default)]
pub struct VertexMetrics {
    pub metrics: Vec<VertexMetric>,
    /// How many are chosen, of which only the first are loaded.
    pub matching: usize,
    /// How many metrics the vertex has; 0 until Flink has collected any.
    pub available: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VertexMetric {
    pub name: String,
    pub max: Option<f64>,
    pub sum: Option<f64>,
}

impl VertexMetric {
    /// Whether the subtasks' values add up to one for the vertex, as counts do. Flink does not
    /// tell a counter from a gauge, so the name has to, also for metrics that a job registers.
    pub fn is_additive(&self) -> bool {
        let name = self.name.rsplit('.').next().unwrap_or(&self.name);
        name.starts_with("num")
            || !words(name)
                .iter()
                .any(|word| NOT_ADDITIVE.contains(&word.as_str()) || is_percentile(word))
    }

    /// Whether it counts all that has been, so that only its rise says something. `values` are
    /// past ones, as a metric that a job registers may turn out to go down.
    pub fn is_count(&self, values: impl Iterator<Item = f64> + Clone) -> bool {
        let name = self.name.rsplit('.').next().unwrap_or(&self.name);
        if !self.is_additive()
            || words(name)
                .iter()
                .any(|word| CURRENT.contains(&word.as_str()))
        {
            return false;
        }
        // Flink's own counts start over when the job restarts.
        let is_flinks = name
            .strip_prefix("num")
            .is_some_and(|rest| rest.starts_with(char::is_uppercase));
        let has_risen = values.clone().next() < values.clone().last();
        is_flinks
            || (has_risen
                && values.clone().all(|value| value.fract() == 0.0)
                && values.clone().zip(values.skip(1)).all(|(a, b)| a <= b))
    }

    /// The value for the vertex as a whole: the sum, or that of the highest subtask.
    pub fn overall(&self) -> Option<f64> {
        if self.is_additive() {
            self.sum
        } else {
            self.max
        }
    }
}

/// The words of `busyTimeMs`, `io-time-ns-avg`, `MAX_LAG` or `IOTime`, in lower case.
fn words(name: &str) -> Vec<String> {
    let mut words = vec![String::new()];
    let mut chars = name.chars().peekable();
    let mut after_upper = false;
    while let Some(c) = chars.next() {
        let starts_word = c.is_uppercase()
            && (!after_upper || chars.peek().is_some_and(|next| next.is_lowercase()));
        after_upper = c.is_uppercase();
        if starts_word || !c.is_alphanumeric() {
            words.push(String::new());
        }
        if c.is_alphanumeric() {
            words.last_mut().unwrap().extend(c.to_lowercase());
        }
    }
    words
}

/// As in `mailboxLatencyMs_p99`, one of the values of a histogram.
fn is_percentile(word: &str) -> bool {
    word.strip_prefix('p')
        .is_some_and(|rest| rest.parse::<u16>().is_ok())
}

/// Flink does not say who registered a metric. A job can only do so in an operator, whose name
/// comes first, so what is left there without Flink's own names is taken for the job's.
fn is_custom(metric: &str) -> bool {
    let mut parts = metric.split('.');
    let (operator, Some(name)) = (parts.next(), parts.next_back()) else {
        return false;
    };
    let name = name.strip_suffix("PerSecond").unwrap_or(name);
    let is_input_watermark = name.starts_with("currentInput") && name.ends_with("Watermark");
    let is_state_access = name.to_lowercase().contains("state")
        && ["Latency", "KeySize", "ValueSize"]
            .iter()
            .any(|measured| name.contains(measured));
    operator != Some("Shuffle")
        && !FLINKS_NAMES.contains(&name)
        && !is_input_watermark
        && !is_state_access
        && !name.ends_with("Materialization")
        && !parts.any(|group| FLINKS_GROUPS.contains(&group))
}

fn choose<'a>(available: &'a [String], choice: &MetricChoice) -> Vec<&'a str> {
    let names = || available.iter().map(String::as_str);
    let mut chosen: Vec<&str> = match choice {
        MetricChoice::Usual => {
            let usual = DEFAULT_METRICS.iter();
            return names()
                .filter(|name| name.ends_with(PENDING_RECORDS))
                .chain(usual.filter_map(|wanted| names().find(|name| name == wanted)))
                .collect();
        }
        MetricChoice::Custom => names().filter(|name| is_custom(name)).collect(),
        MetricChoice::Named(part) => {
            let part = part.to_lowercase();
            names()
                .filter(|name| name.to_lowercase().contains(&part))
                .collect()
        }
    };
    chosen.sort_unstable();
    chosen
}

impl Client {
    /// `vertex` is the path of the vertex.
    pub(super) fn vertex_metrics(
        &self,
        vertex: &str,
        choice: &MetricChoice,
    ) -> anyhow::Result<VertexMetrics> {
        let path = format!("{vertex}/subtasks/metrics");
        let available: Vec<AggregatedMetric> = self.get(&path)?;
        let available: Vec<String> = available.into_iter().map(|metric| metric.id).collect();
        let mut chosen = choose(&available, choice);
        let matching = chosen.len();
        let (query, count) = query(&chosen);
        chosen.truncate(count);
        let mut metrics = Vec::new();
        if !chosen.is_empty() {
            let values: Vec<AggregatedMetric> =
                self.get(&format!("{path}?get={query}&agg=max,sum"))?;
            metrics.extend(chosen.iter().map(|name| {
                let value = values.iter().find(|value| value.id == *name);
                VertexMetric {
                    name: (*name).to_owned(),
                    max: value.and_then(|v| v.max),
                    sum: value.and_then(|v| v.sum),
                }
            }));
        }
        Ok(VertexMetrics {
            metrics,
            matching,
            available: available.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::tests::serve;

    #[test]
    fn chooses_the_usual_ones_or_what_the_filter_matches() {
        let available = [
            "busyTimeMsPerSecond",
            "Source__a.pendingRecords",
            "numRecordsInPerSecond",
            "Join[8].numRecordsIn",
        ]
        .map(str::to_owned);

        assert_eq!(
            choose(&available, &MetricChoice::Usual),
            [
                "Source__a.pendingRecords",
                "numRecordsInPerSecond",
                "busyTimeMsPerSecond"
            ]
        );
        assert_eq!(
            choose(&available, &MetricChoice::Named("RECORDSin".into())),
            ["Join[8].numRecordsIn", "numRecordsInPerSecond"]
        );
        assert!(choose(&available, &MetricChoice::Named("nothing".into())).is_empty());
    }

    #[test]
    fn keeps_a_request_within_what_flink_accepts() {
        let long = "KafkaSource[1].topic.partition".repeat(5);
        let (longest, count) = query(&vec![long.as_str(); 100]);
        assert!(longest.len() <= LONGEST_QUERY && (1..MOST_AT_ONCE).contains(&count));

        assert_eq!(query(&["a"; 100]).1, MOST_AT_ONCE);
        assert_eq!(query(&["a", "b[1]"]), ("a,b%5B1%5D".to_owned(), 2));
    }

    #[test]
    fn loads_the_matching_metrics_with_their_names_encoded() {
        let client = serve(&[
            (
                "/v/subtasks/metrics",
                r#"[{"id":"Join[8].numRecordsIn"},{"id":"mailboxQueueSize"}]"#,
            ),
            (
                "/v/subtasks/metrics?get=Join%5B8%5D.numRecordsIn&agg=max,sum",
                r#"[{"id":"Join[8].numRecordsIn","max":4.0,"sum":7.0}]"#,
            ),
        ]);

        let loaded = client
            .vertex_metrics("/v", &MetricChoice::Named("join".into()))
            .unwrap();

        assert_eq!((loaded.matching, loaded.available), (1, 2));
        assert_eq!(loaded.metrics[0].overall(), Some(7.0));
    }

    #[test]
    fn a_share_of_time_is_not_summed_over_subtasks() {
        let overall = |name: &str| {
            let metric = VertexMetric {
                name: name.into(),
                max: Some(900.0),
                sum: Some(1700.0),
            };
            metric.overall().unwrap()
        };

        assert_eq!(overall("busyTimeMsPerSecond"), 900.0);
        assert_eq!(overall("Shuffle.Netty.Input.numBytesInLocal"), 1700.0);
    }

    #[test]
    fn tells_what_a_job_registers_from_what_flink_does() {
        let custom = [
            "Parse.expiredDropped",
            "Parse.expiredDroppedPerSecond",
            "Parse.orders.sizes_p99",
            "Source__a.deserializer.orders.tooLarge",
            "split.watermarks",
        ];
        let flinks = [
            "busyTimeMsPerSecond",
            "mailboxLatencyMs_p99",
            "Shuffle.Netty.Input.Buffers.inPoolUsage",
            "Parse.numRecordsInPerSecond",
            "Join[8].currentInput1Watermark",
            "Join[8].leftNumLateRecordsDropped",
            "Source__a.watermarkLag",
            "Source__a.split.t-0.watermark.idleTimeMsPerSecond",
            "Source__a.KafkaSourceReader.topic.t.partition.0.currentOffset",
            "Sink__Writer.KafkaProducer.record-send-total",
            "Window.sums.valueStateGetLatency_p99",
            "Window.sums.stateClearLatency_max",
            "Window.sums.mapStatePutValueSize_mean",
            "Window.asyncStateProcessing.numInFlightRecords",
            "Window.sums.rocksdb.num-running-flushes",
        ];
        assert_eq!(custom.iter().find(|name| !is_custom(name)), None);
        assert_eq!(flinks.iter().find(|name| is_custom(name)), None);

        let available = [custom.as_slice(), &flinks].concat();
        let available: Vec<String> = available.into_iter().map(str::to_owned).collect();
        assert_eq!(
            choose(&available, &MetricChoice::Custom).len(),
            custom.len()
        );
    }

    #[test]
    fn adds_up_what_a_job_counts_but_no_shares_times_or_statistics() {
        let is_additive = |name: &&str| {
            VertexMetric {
                name: (*name).into(),
                max: None,
                sum: None,
            }
            .is_additive()
        };
        let counts = [
            "Parse.orders.expiredDropped",
            "Parse.timeoutCount",
            "Window.numLateRecordsDropped",
            "Source__a.pendingRecords",
            "Sink__Committer.failedCommittables",
            "mailboxMailsPerSecond",
            "mailboxQueueSize",
            "Sink.KafkaProducer.record-send-total",
        ];
        let others = [
            "Shuffle.Netty.Input.Buffers.inPoolUsage",
            "checkpointStartDelayNanos",
            "currentInputWatermark",
            "isBackPressured",
            "mailboxLatencyMs_p99",
            "Parse.sizes_p999",
            "Parse.sizes_mean",
            "Parse.cache.hitRate",
            "Source__a.KafkaConsumer.records-lag-max",
            "Source__a.topic.t.partition.0.currentOffset",
            "Source__a.watermarkLag",
            "Parse.lastCheckpointID",
            "Parse.MAX_LAG",
            "Parse.IOTime",
            "Parse.lastEventTimestamp",
        ];
        assert_eq!(counts.iter().find(|name| !is_additive(name)), None);
        assert_eq!(others.iter().find(|name| is_additive(name)), None);
    }

    #[test]
    fn tells_a_count_from_what_is_there_right_now() {
        let is_count = |name: &str, values: &[f64]| {
            VertexMetric {
                name: name.into(),
                max: None,
                sum: None,
            }
            .is_count(values.iter().copied())
        };
        assert!(is_count("Parse.orders.expiredDropped", &[1.0, 1.0, 4.0]));
        assert!(is_count("numRecordsIn", &[9.0, 2.0]), "after a restart");

        assert!(!is_count("Parse.sessions", &[1.0, 4.0, 3.0]));
        assert!(!is_count("Parse.temperature", &[1.0, 1.5]));
        assert!(!is_count("Source__a.assigned-partitions", &[4.0, 4.0]));
        assert!(!is_count("numRecordsInPerSecond", &[1.0, 2.0]));
        assert!(!is_count("Source__a.pendingRecords", &[1.0, 2.0]));
        assert!(!is_count("mailboxQueueSize", &[0.0, 0.0]));
        assert!(!is_count("Join[8].numCachedRecords", &[1.0, 2.0]));
        assert!(!is_count("currentInputWatermark", &[1.0, 2.0]));
    }
}
