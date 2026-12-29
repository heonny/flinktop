//! Metrics of a vertex, chosen by a filter on their names.

use super::{AggregatedMetric, Client, encode_segment};

/// Shown without a filter, in this order.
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
    /// How many names match the filter, of which only the first are loaded.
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

fn choose<'a>(available: &'a [String], filter: &str) -> Vec<&'a str> {
    let names = || available.iter().map(String::as_str);
    if filter.is_empty() {
        let mut chosen: Vec<&str> = names().filter(|n| n.ends_with(PENDING_RECORDS)).collect();
        chosen.extend(
            DEFAULT_METRICS
                .iter()
                .filter_map(|wanted| names().find(|name| name == wanted)),
        );
        return chosen;
    }
    let filter = filter.to_lowercase();
    let mut chosen: Vec<&str> = names()
        .filter(|name| name.to_lowercase().contains(&filter))
        .collect();
    chosen.sort_unstable();
    chosen
}

impl Client {
    /// `vertex` is the path of the vertex.
    pub(super) fn vertex_metrics(
        &self,
        vertex: &str,
        filter: &str,
    ) -> anyhow::Result<VertexMetrics> {
        let path = format!("{vertex}/subtasks/metrics");
        let available: Vec<AggregatedMetric> = self.get(&path)?;
        let available: Vec<String> = available.into_iter().map(|metric| metric.id).collect();
        let mut chosen = choose(&available, filter);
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
            choose(&available, ""),
            [
                "Source__a.pendingRecords",
                "numRecordsInPerSecond",
                "busyTimeMsPerSecond"
            ]
        );
        assert_eq!(
            choose(&available, "RECORDSin"),
            ["Join[8].numRecordsIn", "numRecordsInPerSecond"]
        );
        assert!(choose(&available, "nothing").is_empty());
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

        let loaded = client.vertex_metrics("/v", "join").unwrap();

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
}
