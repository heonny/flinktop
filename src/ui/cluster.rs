use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState};
use unicode_width::UnicodeWidthStr;

use super::advice::{Current, labels, node_advice, unmeasured_nodes};
use super::diagnosis::{push_advice, severity_style, status_line};
use super::{
    MUTED, Scroll, busy_style, clamp_scroll, column_widths, ellipsize, fitted_row, format_ago,
    format_bytes, message, ratio_span,
};
use crate::Lang;
use crate::api::{ClusterConfig, ClusterNodes, JvmLoad, Node, TaskManager};
use crate::diagnosis::{ClusterDiagnosis, Problem};

/// Enough for a finding's headline, evidence and steps on a wide terminal; it scrolls.
const PANEL_WITH_FINDINGS: u16 = 14;
const PANEL: u16 = 6;

/// The JobManager in the first row, then the TaskManagers.
pub fn render(
    frame: &mut Frame,
    area: Rect,
    nodes: &ClusterNodes,
    config: Option<&ClusterConfig>,
    (diagnosis, lang): (&ClusterDiagnosis, Lang),
    selection: &mut TableState,
    scroll: &mut Scroll,
) {
    // Depends on the whole cluster and not on the selected row, so that moving the
    // selection does not make the table jump.
    let panel_height = if diagnosis.confirmed().next().is_some() {
        PANEL_WITH_FINDINGS.min(area.height / 2)
    } else {
        PANEL
    };
    let [summary, table_area, panel] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Fill(1),
        Constraint::Length(panel_height),
    ])
    .areas(area);
    frame.render_widget(summary_line(diagnosis, lang, summary.width.into()), summary);
    let table = nodes_table(nodes, diagnosis, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    // The JobManager, then the TaskManagers.
    super::record_rows(table_area, selection, 1 + nodes.taskmanagers.len());

    let width = usize::from(panel.width.saturating_sub(2));
    let (node, taskmanagers, title, fields) = match selection.selected() {
        Some(0) => (
            Node::JobManager,
            &nodes.taskmanagers[..],
            " JobManager ".to_owned(),
            jobmanager_fields(width),
        ),
        Some(row) => match nodes.taskmanagers.get(row - 1) {
            Some(tm) => (
                Node::TaskManager(tm.id.clone()),
                std::slice::from_ref(tm),
                format!(" {} ", tm.id),
                taskmanager_fields(tm, width),
            ),
            None => return frame.render_widget(message(""), panel),
        },
        None => return frame.render_widget(message(""), panel),
    };
    let current = Current {
        cluster: config,
        job: None,
        taskmanagers,
    };
    let mut lines = Vec::new();
    for finding in diagnosis.of_node(&node) {
        let advice = node_advice(finding, lang);
        push_advice(
            &mut lines,
            &advice,
            finding.severity(),
            (current, lang),
            width,
        );
    }
    lines.extend(fields);
    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    let mut block = Block::bordered().title(title);
    if let Some(range) = clamp_scroll(scroll, rows, panel.height.saturating_sub(2)) {
        block = block.title_bottom(Line::from(format!(" {range}")).right_aligned());
    }
    frame.render_widget(
        Paragraph::new(lines).scroll((scroll.top, 0)).block(block),
        panel,
    );
}

fn summary_line(diagnosis: &ClusterDiagnosis, lang: Lang, width: usize) -> Line<'static> {
    let confirmed = diagnosis.confirmed().next();
    let pending = diagnosis.pending().next();
    let gap = if !diagnosis.unmeasured.is_empty() {
        Some(unmeasured_nodes(&diagnosis.unmeasured, lang))
    } else if !diagnosis.heartbeats_judged {
        Some(labels(lang).watching_heartbeats.to_owned())
    } else {
        None
    };
    status_line(
        confirmed.map(|worst| (node_advice(worst, lang).headline, worst.severity())),
        pending.map(|finding| node_advice(finding, lang).headline),
        gap,
        labels(lang).cluster_clear,
        lang,
        width,
    )
}

/// The node's name, marked like a bottleneck in the vertex table when it has a finding.
/// Findings come with the most severe first.
fn node_cell(node: &Node, diagnosis: &ClusterDiagnosis) -> Span<'static> {
    match diagnosis.of_node(node).next() {
        Some(worst) => Span::styled(
            format!("●{}", node.label()),
            severity_style(worst.severity()),
        ),
        None => Span::raw(node.label().to_owned()),
    }
}

fn nodes_table<'a>(nodes: &'a ClusterNodes, diagnosis: &ClusterDiagnosis, area: Rect) -> Table<'a> {
    let widths = [
        Constraint::Fill(1),
        Constraint::Length(10),
        Constraint::Length(5),
        Constraint::Length(19),
        Constraint::Length(4),
        Constraint::Length(19),
        Constraint::Length(10),
    ];
    let columns = column_widths(area, &widths);
    let jobmanager = {
        let load = nodes.jobmanager.as_ref();
        let heap_max = load.and_then(|l| l.heap_max);
        let [cpu, heap, ratio] = jvm_cells(load, heap_max);
        let cells: [Span; 7] = [
            node_cell(&Node::JobManager, diagnosis),
            "-".into(),
            cpu,
            heap,
            ratio,
            "-".into(),
            "-".into(),
        ];
        fitted_row(cells, &columns)
    };
    let taskmanagers = nodes.taskmanagers.iter().map(|tm| {
        let load = tm.load.as_ref();
        let [cpu, heap, ratio] = jvm_cells(load, Some(tm.hardware.free_memory));
        let managed_used = load.and_then(|l| l.managed_used);
        let cells: [Span; 7] = [
            node_cell(&Node::TaskManager(tm.id.clone()), diagnosis),
            format!("{}/{}", tm.slots_number - tm.free_slots, tm.slots_number).into(),
            cpu,
            heap,
            ratio,
            used_of(managed_used, Some(tm.memory_configuration.managed_memory)).into(),
            format_ago(tm.last_heartbeat).into(),
        ];
        fitted_row(cells, &columns)
    });
    let rows = std::iter::once(jobmanager).chain(taskmanagers);
    let header = [
        "ID",
        "SLOTS USED",
        "CPU",
        "HEAP",
        "",
        "MANAGED MEMORY",
        "HEARTBEAT",
    ];
    Table::new(rows, widths)
        .header(Row::new(header).bold())
        .block(Block::bordered().title(format!(
            " JobManager and TaskManagers ({}) ",
            nodes.taskmanagers.len()
        )))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

/// CPU, heap used of max, and the heap share.
fn jvm_cells(load: Option<&JvmLoad>, heap_max: Option<i64>) -> [Span<'static>; 3] {
    let heap_used = load.and_then(|l| l.heap_used);
    let heap_ratio = heap_used
        .zip(heap_max.filter(|max| *max > 0))
        .map(|(used, max)| used as f64 / max as f64);
    [
        ratio_span(load.and_then(|l| l.cpu_load), busy_style),
        used_of(heap_used, heap_max).into(),
        ratio_span(heap_ratio, busy_style),
    ]
}

fn used_of(used: Option<i64>, total: Option<i64>) -> String {
    let show = |bytes: Option<i64>| bytes.map_or_else(|| "-".to_owned(), format_bytes);
    format!("{} / {}", show(used), show(total))
}

fn jobmanager_fields(width: usize) -> Vec<Line<'static>> {
    let hint = "Enter opens the JobManager's log, stdout, log files and thread dump.";
    vec![Line::from(ellipsize(hint.fg(MUTED), width))]
}

/// Where the TaskManager runs, its hardware, and how Flink split its memory.
fn taskmanager_fields(tm: &TaskManager, width: usize) -> Vec<Line<'static>> {
    let memory = &tm.memory_configuration;
    let groups = [
        vec![("path", tm.path.clone())],
        vec![
            ("data port", tm.data_port.to_string()),
            ("cpu cores", tm.hardware.cpu_cores.to_string()),
            ("physical memory", format_bytes(tm.hardware.physical_memory)),
            (
                "total process memory",
                format_bytes(memory.total_process_memory),
            ),
        ],
        vec![
            ("framework heap", format_bytes(memory.framework_heap)),
            ("task heap", format_bytes(memory.task_heap)),
            (
                "framework off-heap",
                format_bytes(memory.framework_off_heap),
            ),
            ("task off-heap", format_bytes(memory.task_off_heap)),
        ],
        vec![
            ("network", format_bytes(memory.network_memory)),
            ("managed", format_bytes(memory.managed_memory)),
            ("metaspace", format_bytes(memory.jvm_metaspace)),
            ("overhead", format_bytes(memory.jvm_overhead)),
        ],
    ];
    groups
        .into_iter()
        .flat_map(|group| pack_fields(group, width))
        .collect()
}

/// As many fields to a line as fit, so the number of lines, and with it the scroll
/// range, is exact.
fn pack_fields(fields: Vec<(&'static str, String)>, width: usize) -> Vec<Line<'static>> {
    const GAP: usize = 3;
    let mut lines = Vec::new();
    let mut line: Vec<Span<'static>> = Vec::new();
    let mut used = 0;
    for (label, value) in fields {
        let field_width = label.width() + 1 + value.width();
        if used > 0 && used + GAP + field_width > width {
            lines.push(Line::from(std::mem::take(&mut line)));
            used = 0;
        }
        if used > 0 {
            line.push(" ".repeat(GAP).into());
            used += GAP;
        }
        line.push(format!("{label} ").fg(MUTED));
        line.push(value.into());
        used += field_width;
    }
    lines.push(Line::from(line));
    lines
}

#[cfg(test)]
mod tests {
    use super::pack_fields;

    #[test]
    fn packs_fields_into_lines_that_fit() {
        let fields = || {
            vec![
                ("a", "11".to_owned()),
                ("b", "22".to_owned()),
                ("c", "3".to_owned()),
            ]
        };
        let text = |width| -> Vec<String> {
            pack_fields(fields(), width)
                .iter()
                .map(ToString::to_string)
                .collect()
        };

        assert_eq!(text(80), ["a 11   b 22   c 3"]);
        assert_eq!(text(11), ["a 11   b 22", "c 3"]);
        assert_eq!(text(1), ["a 11", "b 22", "c 3"]);
    }
}
