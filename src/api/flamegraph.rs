//! Stack samples of a vertex's task threads.

use anyhow::{Context, bail};
use serde::Deserialize;

use super::{Client, without_credentials};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlameMode {
    Mixed,
    OnCpu,
    OffCpu,
}

impl FlameMode {
    pub fn title(self) -> &'static str {
        match self {
            Self::Mixed => "Mixed",
            Self::OnCpu => "On-CPU",
            Self::OffCpu => "Off-CPU",
        }
    }

    pub fn next(self) -> Self {
        match self {
            Self::Mixed => Self::OnCpu,
            Self::OnCpu => Self::OffCpu,
            Self::OffCpu => Self::Mixed,
        }
    }

    fn parameter(self) -> &'static str {
        match self {
            Self::Mixed => "full",
            Self::OnCpu => "on_cpu",
            Self::OffCpu => "off_cpu",
        }
    }
}

pub enum FlameGraph {
    Disabled,
    /// The vertex has ended, so there are no threads to sample.
    Ended,
    /// Flink samples only once someone asks, which takes some seconds.
    Sampling,
    Sampled {
        root: Frame,
        /// Epoch millis.
        at: i64,
    },
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Frame {
    pub name: String,
    /// Samples that have this frame on their stack.
    pub value: i64,
    pub children: Vec<Frame>,
}

#[derive(Deserialize)]
struct Response {
    #[serde(rename = "endTimestamp")]
    end_timestamp: i64,
    data: Option<Frame>,
}

/// Each frame nests two levels. Flink cuts stacks at `rest.flamegraph.stack-depth`, 100
/// by default, which is already past the 128 levels serde_json allows on its own. The
/// parser recurses, so there has to be some limit.
const DEEPEST_NESTING: usize = 600;

fn nesting(json: &str) -> usize {
    let (mut depth, mut deepest) = (0usize, 0);
    let (mut in_string, mut is_escaped) = (false, false);
    for byte in json.bytes() {
        if in_string {
            match byte {
                _ if is_escaped => is_escaped = false,
                b'\\' => is_escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

fn parse(json: &str) -> anyhow::Result<FlameGraph> {
    if nesting(json) > DEEPEST_NESTING {
        bail!("the stacks are too deep to show");
    }
    let mut deserializer = serde_json::Deserializer::from_str(json);
    deserializer.disable_recursion_limit();
    let response = Response::deserialize(&mut deserializer)?;
    Ok(match (response.end_timestamp, response.data) {
        (at, Some(root)) if at >= 0 => FlameGraph::Sampled { root, at },
        // The codes of Flink's `VertexFlameGraph`.
        (-1, _) => FlameGraph::Ended,
        (-2, _) => FlameGraph::Disabled,
        _ => FlameGraph::Sampling,
    })
}

impl Client {
    pub(super) fn flame_graph(&self, vertex: &str, mode: FlameMode) -> anyhow::Result<FlameGraph> {
        let url = format!(
            "{}{vertex}/flamegraph?type={}",
            self.base_url,
            mode.parameter()
        );
        let json = self
            .agent
            .get(&url)
            .call()
            .and_then(|mut response| response.body_mut().read_to_string())
            .with_context(|| format!("GET {}", without_credentials(&url)))?;
        parse(&json).with_context(|| format!("GET {}", without_credentials(&url)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tells_disabled_ended_and_sampling_apart() {
        let state = |code: i64| parse(&format!(r#"{{"endTimestamp":{code}}}"#)).unwrap();

        assert!(matches!(state(-1), FlameGraph::Ended));
        assert!(matches!(state(-2), FlameGraph::Disabled));
        assert!(matches!(state(-3), FlameGraph::Sampling));
    }

    #[test]
    fn reads_stacks_of_the_default_depth_and_refuses_absurd_ones() {
        let stack = |depth: usize| {
            let open = r#"{"name":"f[","value":1,"children":["#.repeat(depth);
            let close = "]}".repeat(depth);
            parse(&format!(r#"{{"endTimestamp":5,"data":{open}{close}}}"#))
        };

        let Ok(FlameGraph::Sampled { root, at: 5 }) = stack(100) else {
            panic!("expected samples");
        };
        assert_eq!(root.children[0].name, "f[");
        assert!(stack(100_000).is_err());
    }
}
