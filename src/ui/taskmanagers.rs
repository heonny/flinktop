use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Paragraph, Row, Table, TableState, Wrap};

use super::{busy_style, column_widths, fitted_row, format_ago, format_bytes, message, ratio_span};
use crate::api::TaskManager;

pub fn render(
    frame: &mut Frame,
    area: Rect,
    taskmanagers: &[TaskManager],
    selection: &mut TableState,
) {
    if taskmanagers.is_empty() {
        frame.render_widget(message("No TaskManagers are registered."), area);
        return;
    }
    let [table_area, panel] =
        Layout::vertical([Constraint::Fill(1), Constraint::Length(6)]).areas(area);
    let table = taskmanagers_table(taskmanagers, table_area);
    frame.render_stateful_widget(table, table_area, selection);
    let selected = selection.selected().and_then(|row| taskmanagers.get(row));
    frame.render_widget(taskmanager_panel(selected), panel);
}

fn taskmanagers_table(taskmanagers: &[TaskManager], area: Rect) -> Table<'_> {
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
    let rows = taskmanagers.iter().map(|tm| {
        let load = tm.load.as_ref();
        let heap_used = load.and_then(|l| l.heap_used);
        let heap_max = tm.hardware.free_memory;
        let heap_ratio = heap_used
            .filter(|_| heap_max > 0)
            .map(|used| used as f64 / heap_max as f64);
        let managed_used = load.and_then(|l| l.managed_used);
        let cells: [Span; 7] = [
            tm.id.as_str().into(),
            format!("{}/{}", tm.slots_number - tm.free_slots, tm.slots_number).into(),
            ratio_span(load.and_then(|l| l.cpu_load), busy_style),
            used_of(heap_used, heap_max).into(),
            ratio_span(heap_ratio, busy_style),
            used_of(managed_used, tm.memory_configuration.managed_memory).into(),
            format_ago(tm.last_heartbeat).into(),
        ];
        fitted_row(cells, &columns)
    });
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
        .block(Block::bordered().title(format!(" TaskManagers ({}) ", taskmanagers.len())))
        .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
}

fn used_of(used: Option<i64>, total: i64) -> String {
    let used = used.map_or_else(|| "-".to_owned(), format_bytes);
    format!("{used} / {}", format_bytes(total))
}

/// Where the TaskManager runs, its hardware, and how Flink split its memory.
fn taskmanager_panel(tm: Option<&TaskManager>) -> Paragraph<'_> {
    let Some(tm) = tm else {
        return message("");
    };
    let memory = &tm.memory_configuration;
    let field = |label: &'static str, value: String| {
        [format!("{label} ").dark_gray(), value.into(), "   ".into()]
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
        Line::from(vec!["path ".dark_gray(), tm.path.as_str().into()]),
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
