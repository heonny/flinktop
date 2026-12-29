//! Past values of the metrics on screen. Flink's REST API only knows the current ones.

use std::collections::BTreeMap;

use crate::api::VertexMetrics;

/// More than fit on a screen, about 8 minutes at the default refresh interval.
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

/// Of one vertex; it starts over with another one.
#[derive(Debug, Default)]
pub struct MetricHistory {
    vertex: (String, String),
    series: BTreeMap<String, Series>,
}

impl MetricHistory {
    pub fn record(&mut self, jid: &str, vertex_id: &str, metrics: &VertexMetrics) {
        if (self.vertex.0.as_str(), self.vertex.1.as_str()) != (jid, vertex_id) {
            self.vertex = (jid.to_owned(), vertex_id.to_owned());
            self.series.clear();
        }
        // A metric that is no longer loaded would show a gap as if it were none.
        self.series
            .retain(|name, _| metrics.metrics.iter().any(|metric| metric.name == *name));
        for metric in &metrics.metrics {
            if let Some(value) = metric.overall() {
                let series = self.series.entry(metric.name.clone()).or_default();
                series.push(value);
            }
        }
    }

    /// For a time without samples, which would otherwise not show as a gap.
    pub fn clear(&mut self) {
        self.series.clear();
    }

    pub fn of(&self, metric: &str) -> &[f64] {
        self.series.get(metric).map_or(&[], Series::values)
    }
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

    #[test]
    fn starts_over_for_another_vertex_and_for_a_metric_that_was_away() {
        let mut history = MetricHistory::default();
        history.record("j", "v", &metrics(&["a", "b"], 1.0));
        history.record("j", "v", &metrics(&["a"], 2.0));
        history.record("j", "v", &metrics(&["a", "b"], 3.0));
        assert_eq!(history.of("a"), [1.0, 2.0, 3.0]);
        assert_eq!(history.of("b"), [3.0]);

        history.record("j", "w", &metrics(&["a"], 4.0));
        assert_eq!(history.of("a"), [4.0]);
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
