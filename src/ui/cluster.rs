use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState, Wrap};

use super::{
    MUTED, busy_style, column_widths, fitted_row, format_ago, format_bytes, message, ratio_span,
};
use crate::api::{ClusterNodes, JvmLoad, TaskManager};

/// The JobManager in the first row, then the TaskManagers.
pub fn render(frame: &mut Frame, area: Rect, nodes: &ClusterNodes, selection: &mut TableState) {
    let [table_area, panel] =
        Layout::vertical([Constraint::Fill(1), Constraint::Length(6)]).areas(area);
    let table = nodes_table(nodes, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    let panel_widget = match selection.selected() {
        Some(0) => jobmanager_panel(),
        Some(row) => taskmanager_panel(nodes.taskmanagers.get(row - 1)),
        None => message(""),
    };
    frame.render_widget(panel_widget, panel);
}

fn nodes_table(nodes: &ClusterNodes, area: Rect) -> Table<'_> {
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
            "JobManager".into(),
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
            tm.id.as_str().into(),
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

fn jobmanager_panel() -> Paragraph<'static> {
    message("Enter opens the JobManager's log, stdout, log files and thread dump.".fg(MUTED))
        .block(Block::bordered().title(" JobManager "))
}

/// Where the TaskManager runs, its hardware, and how Flink split its memory.
fn taskmanager_panel(tm: Option<&TaskManager>) -> Paragraph<'_> {
    let Some(tm) = tm else {
        return message("");
    };
    let memory = &tm.memory_configuration;
    let field = |label: &'static str, value: String| {
        [format!("{label} ").fg(MUTED), value.into(), "   ".into()]
    };
    let fields = |pairs: Vec<(&'static str, String)>| {
        Line::from(
            pairs
                .into_iter()
                .flat_map(|(label, value)| field(label, value))
                .collect::<Vec<_>>(),
        )
    };
    Paragraph::new(vec![
        Line::from(vec!["path ".fg(MUTED), tm.path.as_str().into()]),
        fields(vec![
            ("data port", tm.data_port.to_string()),
            ("cpu cores", tm.hardware.cpu_cores.to_string()),
            ("physical memory", format_bytes(tm.hardware.physical_memory)),
            (
                "total process memory",
                format_bytes(memory.total_process_memory),
            ),
        ]),
        fields(vec![
            ("framework heap", format_bytes(memory.framework_heap)),
            ("task heap", format_bytes(memory.task_heap)),
            (
                "framework off-heap",
                format_bytes(memory.framework_off_heap),
            ),
            ("task off-heap", format_bytes(memory.task_off_heap)),
        ]),
        fields(vec![
            ("network", format_bytes(memory.network_memory)),
            ("managed", format_bytes(memory.managed_memory)),
            ("metaspace", format_bytes(memory.jvm_metaspace)),
            ("overhead", format_bytes(memory.jvm_overhead)),
        ]),
    ])
    .wrap(Wrap { trim: true })
    .block(Block::bordered().title(format!(" {} ", tm.id)))
}
