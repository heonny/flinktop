//! A node's configuration, environment and metrics as text, so that they scroll and
//! search like its logs.

use std::collections::BTreeMap;

use unicode_width::UnicodeWidthStr;

use crate::api::{Environment, Jar, NodeMetrics};
use crate::history::Series;
use crate::ui::{format_ago, format_bytes, format_count, format_millis, sparkline};

/// What the Metrics tab draws over time, since it was opened.
#[derive(Default)]
pub struct NodeHistory(BTreeMap<&'static str, Series>);

impl NodeHistory {
    pub fn record(&mut self, metrics: &NodeMetrics) {
        let load = metrics.number("Status.JVM.CPU.Load");
        let used = |area: &str| metrics.number(&format!("Status.JVM.Memory.{area}"));
        for (label, value) in [
            ("Heap", used("Heap.Used")),
            ("Metaspace", used("Metaspace.Used")),
            ("Direct", used("Direct.MemoryUsed")),
            (
                "GC load",
                metrics.number("Status.JVM.GarbageCollector.All.TimeMsPerSecond"),
            ),
            ("CPU load", load),
        ] {
            if let Some(value) = value {
                self.0.entry(label).or_default().push(value);
            }
        }
    }
}

/// Names longer than this do not push the values of all others further right.
const LONGEST_ALIGNED_NAME: usize = 48;

pub fn configuration(options: &BTreeMap<String, String>) -> String {
    let longest = options.keys().map(|name| name.width()).max().unwrap_or(0);
    let column = longest.min(LONGEST_ALIGNED_NAME);
    let lines: Vec<String> = options
        .iter()
        .map(|(name, value)| format!("{}  {value}", padded(name, column)))
        .collect();
    lines.join("\n")
}

pub fn environment(environment: &Environment, jars: Option<&[Jar]>) -> String {
    let jvm = &environment.jvm;
    let section = |title: &str, lines: &[String]| {
        let lines: Vec<String> = lines.iter().map(|line| format!("  {line}")).collect();
        format!("{title} ({})\n{}", lines.len(), lines.join("\n"))
    };
    [
        format!("JVM\n  {}\n  {}", jvm.version, jvm.arch),
        section("JVM options", &jvm.options),
        section("Classpath", &environment.classpath),
        match jars {
            None => {
                "Uploaded jars\n  Not available: the cluster takes no uploads, or did not answer."
                    .to_owned()
            }
            Some(jars) => {
                let line = |jar: &Jar| format!("{}  {}", jar.name, format_ago(jar.uploaded));
                section("Uploaded jars", &jars.iter().map(line).collect::<Vec<_>>())
            }
        },
    ]
    .join("\n\n")
}

pub fn metrics(metrics: &NodeMetrics, history: &NodeHistory) -> String {
    let bytes = |name: &str| or_dash(metrics.integer(name).map(format_bytes));
    let count = |name: &str| or_dash(metrics.integer(name).map(format_count));
    let mut blocks = Vec::new();

    let mut memory = vec![row(["Memory", "USED", "COMMITTED", "MAX"])];
    for (label, area) in [
        ("Heap", "Heap"),
        ("Non-heap", "NonHeap"),
        ("Metaspace", "Metaspace"),
    ] {
        let part = |part: &str| bytes(&format!("Status.JVM.Memory.{area}.{part}"));
        memory.push(row([
            &format!("  {label}"),
            &part("Used"),
            &part("Committed"),
            &part("Max"),
        ]));
    }
    if metrics.has("Status.Flink.Memory.Managed.Total") {
        memory.push(row([
            "  Managed",
            &bytes("Status.Flink.Memory.Managed.Used"),
            "-",
            &bytes("Status.Flink.Memory.Managed.Total"),
        ]));
    }
    blocks.push(memory);

    let mut buffers = vec![row(["Buffers", "USED", "CAPACITY", "COUNT"])];
    for area in ["Direct", "Mapped"] {
        let name = |part: &str| format!("Status.JVM.Memory.{area}.{part}");
        buffers.push(row([
            &format!("  {area}"),
            &bytes(&name("MemoryUsed")),
            &bytes(&name("TotalCapacity")),
            &count(&name("Count")),
        ]));
    }
    blocks.push(buffers);

    if metrics.has("Status.Shuffle.Netty.TotalMemory") {
        let used_of_total = |label: &str, unit: &dyn Fn(&str) -> String, name: &str| {
            let value = |part: &str| unit(&format!("Status.Shuffle.Netty.{part}{name}"));
            row([label, &value("Used"), &value("Available"), &value("Total")])
        };
        blocks.push(vec![
            row(["Network", "USED", "AVAILABLE", "TOTAL"]),
            used_of_total("  Memory", &bytes, "Memory"),
            used_of_total("  Segments", &count, "MemorySegments"),
        ]);
    }

    let mut collections = vec![row(["Garbage collection", "COUNT", "TIME", "LOAD"])];
    for collector in metrics.garbage_collectors() {
        let name = |part: &str| format!("Status.JVM.GarbageCollector.{collector}.{part}");
        let load = metrics.number(&name("TimeMsPerSecond"));
        collections.push(row([
            &format!("  {}", collector.replace('_', " ")),
            &count(&name("Count")),
            &or_dash(metrics.integer(&name("Time")).map(format_millis)),
            &or_dash(load.map(|ms| format!("{:.1}%", ms / 10.0))),
        ]));
    }
    blocks.push(collections);

    // The JVM reports -1 for what it cannot measure.
    let cpu_time = metrics.integer("Status.JVM.CPU.Time").filter(|ns| *ns >= 0);
    let cpu_load = metrics
        .number("Status.JVM.CPU.Load")
        .filter(|load| *load >= 0.0);
    let process = [
        (
            "CPU load",
            or_dash(cpu_load.map(|l| format!("{:.1}%", l * 100.0))),
        ),
        (
            "CPU time",
            or_dash(cpu_time.map(|ns| format_millis(ns / 1_000_000))),
        ),
        ("Threads", count("Status.JVM.Threads.Count")),
        (
            "Classes loaded",
            count("Status.JVM.ClassLoader.ClassesLoaded"),
        ),
        (
            "Classes unloaded",
            count("Status.JVM.ClassLoader.ClassesUnloaded"),
        ),
        ("Open files", count("Status.JVM.FileDescriptor.Open")),
        ("Open files limit", count("Status.JVM.FileDescriptor.Max")),
    ];
    let mut lines = vec!["Process".to_owned()];
    lines.extend(
        process
            .iter()
            .map(|(label, value)| row([&format!("  {label}"), value, "", ""])),
    );
    blocks.push(lines);

    let mut past = vec!["Since this tab was opened, from zero to the highest".to_owned()];
    past.extend(history.0.iter().map(|(label, series)| {
        let label = padded(&format!("  {label}"), HISTORY_START);
        label + &sparkline(series.values(), ROW - HISTORY_START)
    }));
    blocks.push(past);

    let blocks: Vec<String> = blocks.iter().map(|lines| lines.join("\n")).collect();
    blocks.join("\n\n")
}

fn or_dash(value: Option<String>) -> String {
    value.unwrap_or_else(|| "-".to_owned())
}

const ROW: usize = 66;
const HISTORY_START: usize = 14;

/// `ROW` columns, which fit an 80 column terminal without wrapping.
fn row([label, a, b, c]: [&str; 4]) -> String {
    format!("{label:<28}{a:>14}{b:>12}{c:>12}")
        .trim_end()
        .to_owned()
}

fn padded(text: &str, width: usize) -> String {
    let padding = width.saturating_sub(text.width());
    format!("{text}{}", " ".repeat(padding))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligns_options_except_after_a_very_long_name() {
        let long = "x".repeat(60);
        let options = [("a.b", "1"), ("rest.port", "8081"), (long.as_str(), "2")]
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .into();

        let text = configuration(&options);
        let lines: Vec<&str> = text.lines().collect();

        assert_eq!(lines[0].find('1'), Some(50));
        assert_eq!(lines[1].find("8081"), Some(50));
        assert_eq!(lines[2], format!("{long}  2"));
    }

    #[test]
    fn shows_a_missing_metric_as_unknown_and_leaves_out_what_a_jobmanager_lacks() {
        let jobmanager = NodeMetrics::new([
            ("Status.JVM.Memory.Heap.Used", "1048576"),
            ("Status.JVM.Memory.NonHeap.Max", "-1"),
            ("Status.JVM.CPU.Load", "-1.0"),
            ("Status.JVM.CPU.Time", "-1"),
            ("Status.JVM.FileDescriptor.Max", "1073741816"),
            ("Status.JVM.GarbageCollector.All.Count", "3"),
            ("Status.JVM.GarbageCollector.All.TimeMsPerSecond", "125.0"),
            ("Status.JVM.GarbageCollector.G1_Old_Generation.Time", "18"),
        ]);

        let mut history = NodeHistory::default();
        for _ in 0..100 {
            history.record(&jobmanager);
        }
        let text = metrics(&jobmanager, &history);
        let words = |label: &str| -> Vec<&str> {
            let line = text.lines().find(|line| line.trim().starts_with(label));
            line.unwrap_or_else(|| panic!("no {label} in {text}"))
                .trim()[label.len()..]
                .split_whitespace()
                .collect()
        };

        assert_eq!(words("Heap"), ["1.0", "MB", "-", "-"]);
        assert_eq!(words("Non-heap"), ["-", "-", "-"]);
        assert_eq!(words("All"), ["3", "-", "12.5%"]);
        assert_eq!(words("G1 Old Generation"), ["-", "18ms", "-"]);
        assert_eq!(words("CPU load"), ["-"]);
        assert_eq!(words("CPU time"), ["-"]);
        let limit = text.lines().find(|line| line.contains("limit")).unwrap();
        assert!(
            limit.ends_with(" 1,073,741,816") && limit.len() == 42,
            "{limit}"
        );
        assert!(!text.contains("Managed") && !text.contains("Network"));
        assert!(text.lines().all(|line| line.width() <= ROW));
        assert!(text.ends_with(&"█".repeat(ROW - HISTORY_START)), "{text}");
    }
}
