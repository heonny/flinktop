//! Past values of the metrics on screen. Flink's REST API only knows the current ones.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::api::VertexMetrics;

/// More than fit on a screen.
const KEPT: usize = 240;

#[derive(Debug, Default, Clone)]
pub struct Series(Vec<f64>);

impl Series {
    pub fn push(&mut self, value: f64) {
        if self.0.len() == KEPT {
            self.0.remove(0);
        }
        self.0.push(value);
    }

    pub fn values(&self) -> &[f64] {
        &self.0
    }
}

/// Flink collects metrics every 10 seconds unless `metrics.fetcher.update-interval` says
/// otherwise. Values that have not changed for longer than the first are taken to have stayed the
/// same; where changes come further apart, that takes longer, up to the second.
const UNCHANGED: (Duration, Duration) = (Duration::from_secs(15), Duration::from_secs(90));

/// Of one vertex and one choice of metrics; it starts over with another.
#[derive(Debug, Default)]
pub struct MetricHistory {
    vertex: (String, String),
    last: Vec<(String, Option<f64>)>,
    recorded_at: Option<Instant>,
    changed_at: Option<Instant>,
    /// The shortest time between two changes, which is how often Flink collects.
    collected_every: Option<Duration>,
    series: BTreeMap<String, Vec<(Instant, f64)>>,
}

impl MetricHistory {
    /// Keeps one sample for each time that Flink collected, however often it was asked.
    pub fn record(&mut self, jid: &str, vertex_id: &str, metrics: &VertexMetrics, now: Instant) {
        let current: Vec<_> = metrics
            .metrics
            .iter()
            .map(|metric| (metric.name.clone(), metric.overall()))
            .collect();
        let names = |values: &[(String, Option<f64>)]| -> Vec<String> {
            values.iter().map(|(name, _)| name.clone()).collect()
        };
        if (self.vertex.0.as_str(), self.vertex.1.as_str()) != (jid, vertex_id)
            || names(&self.last) != names(&current)
        {
            self.clear();
            self.vertex = (jid.to_owned(), vertex_id.to_owned());
        }
        // A metric whose value was not loaded, before or now, says nothing about a change.
        let has_changed = self.recorded_at.is_none()
            || self
                .last
                .iter()
                .zip(&current)
                .any(|(was, is)| matches!((was.1, is.1), (Some(was), Some(is)) if was != is));
        let unchanged = self
            .collected_every
            .map_or(UNCHANGED.0, |every| every.mul_f64(1.5))
            .clamp(UNCHANGED.0, UNCHANGED.1);
        if !has_changed
            && self
                .recorded_at
                .is_some_and(|at| now.duration_since(at) < unchanged)
        {
            // A row that has scrolled in starts its chart now, not with the next sample of all.
            for (metric, last) in metrics.metrics.iter().zip(&mut self.last) {
                if let Some(value) = metric.overall()
                    && !self.series.contains_key(&metric.name)
                {
                    self.series.insert(metric.name.clone(), vec![(now, value)]);
                    last.1 = Some(value);
                }
            }
            return;
        }
        // The first sample is no change: it was collected some unknown time before.
        if has_changed && self.recorded_at.is_some() {
            if let Some(at) = self.changed_at {
                let gap = now.duration_since(at);
                self.collected_every = Some(self.collected_every.map_or(gap, |e| e.min(gap)));
            }
            self.changed_at = Some(now);
        }
        for metric in &metrics.metrics {
            if let Some(value) = metric.overall() {
                let series = self.series.entry(metric.name.clone()).or_default();
                if series.len() == KEPT {
                    series.remove(0);
                }
                series.push((now, value));
            }
        }
        self.last = current;
        self.recorded_at = Some(now);
    }

    /// For a time without samples, which would otherwise not show as a gap.
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    pub fn of(&self, metric: &str) -> &[(Instant, f64)] {
        self.series.get(metric).map_or(&[], Vec::as_slice)
    }
}

/// How fast a count rose between two samples. The first two are left out: the first was
/// collected some unknown time before it was read. A count that starts over counts as none.
pub fn per_second(samples: &[(Instant, f64)]) -> Vec<f64> {
    samples
        .windows(2)
        .skip(1)
        .map(|pair| {
            let seconds = pair[1].0.duration_since(pair[0].0).as_secs_f64();
            (pair[1].1 - pair[0].1).max(0.0) / seconds.max(0.1)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::VertexMetric;

    fn metrics(names: &[&str], value: f64) -> VertexMetrics {
        VertexMetrics {
            metrics: names
                .iter()
                .map(|name| VertexMetric {
                    name: (*name).to_owned(),
                    max: Some(value),
                    sum: Some(value),
                })
                .collect(),
            ..VertexMetrics::default()
        }
    }

    fn values(history: &MetricHistory, name: &str) -> Vec<f64> {
        history.of(name).iter().map(|(_, value)| *value).collect()
    }

    #[test]
    fn a_value_that_scrolls_out_of_what_is_loaded_is_no_change() {
        let mut history = MetricHistory::default();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        history.record("j", "v", &metrics(&["a", "b"], 1.0), at(0));
        history.record("j", "v", &metrics(&["a", "b"], 2.0), at(10));

        let mut scrolled = metrics(&["a", "b"], 2.0);
        (scrolled.metrics[1].max, scrolled.metrics[1].sum) = (None, None);
        history.record("j", "v", &scrolled, at(11));
        history.record("j", "v", &metrics(&["a", "b"], 3.0), at(20));

        assert_eq!(history.collected_every, Some(Duration::from_secs(10)));
        assert_eq!(values(&history, "b"), [1.0, 2.0, 3.0]);
    }

    #[test]
    fn a_row_that_scrolls_in_starts_its_chart_at_once() {
        let mut history = MetricHistory::default();
        let start = Instant::now();
        let mut first_rows = metrics(&["a", "b"], 1.0);
        (first_rows.metrics[1].max, first_rows.metrics[1].sum) = (None, None);
        let mut last_rows = metrics(&["a", "b"], 5.0);
        (last_rows.metrics[0].max, last_rows.metrics[0].sum) = (None, None);
        history.record("j", "v", &first_rows, start);

        history.record("j", "v", &last_rows, start + Duration::from_secs(1));
        history.record("j", "v", &last_rows, start + Duration::from_secs(2));

        assert_eq!(
            (values(&history, "a"), values(&history, "b")),
            (vec![1.0], vec![5.0])
        );
    }

    #[test]
    fn starts_over_for_another_vertex_and_for_other_metrics() {
        let mut history = MetricHistory::default();
        let now = Instant::now();
        history.record("j", "v", &metrics(&["a", "b"], 1.0), now);
        history.record("j", "v", &metrics(&["a", "b"], 2.0), now);
        assert_eq!(values(&history, "a"), [1.0, 2.0]);

        history.record("j", "v", &metrics(&["a"], 2.0), now);
        assert_eq!(values(&history, "a"), [2.0]);
        assert!(history.of("b").is_empty());

        history.record("j", "w", &metrics(&["a"], 4.0), now);
        assert_eq!(values(&history, "a"), [4.0]);
    }

    #[test]
    fn takes_a_value_once_until_flink_collects_again() {
        let mut history = MetricHistory::default();
        let start = Instant::now();
        for (second, value) in [(0, 5.0), (2, 5.0), (4, 6.0), (6, 6.0), (8, 7.0)] {
            let now = start + Duration::from_secs(second);
            history.record("j", "v", &metrics(&["a"], value), now);
        }
        assert_eq!(history.of("a").len(), 3);
        // It did not change at all for a while.
        for second in [10, 22, 23, 24] {
            let now = start + Duration::from_secs(second);
            history.record("j", "v", &metrics(&["a"], 7.0), now);
        }
        assert_eq!(history.of("a").len(), 4);
    }

    #[test]
    fn a_steady_rise_stays_steady_when_flink_collects_every_30_seconds() {
        let mut history = MetricHistory::default();
        let start = Instant::now();
        for second in (0..300).step_by(2) {
            let collected = f64::from(second / 30) * 300.0;
            let now = start + Duration::from_secs(second as u64);
            history.record("j", "v", &metrics(&["a"], collected), now);
        }
        // Until it has seen two changes it does not know better.
        let rates = per_second(&history.of("a")[4..]);
        assert!(rates.len() >= 5);
        assert!(rates.iter().all(|rate| *rate == 10.0), "{rates:?}");
    }

    #[test]
    fn tells_how_fast_a_count_rises() {
        let start = Instant::now();
        let at = |second, value| (start + Duration::from_secs(second), value);
        let samples = [
            at(0, 100.0),
            at(2, 200.0),
            at(12, 300.0),
            at(22, 300.0),
            at(32, 5.0),
        ];
        assert_eq!(per_second(&samples), [10.0, 0.0, 0.0]);
        assert!(per_second(&samples[..2]).is_empty());
    }

    #[test]
    fn keeps_only_the_latest_values() {
        let mut series = Series::default();
        for value in 0..KEPT + 5 {
            series.push(value as f64);
        }
        assert_eq!(series.values().len(), KEPT);
        assert_eq!(series.values()[0], 5.0);
    }
}
