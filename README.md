# flinktop

[한국어](README.ko.md)

Terminal UI monitor for Apache Flink clusters.

![Jobs view: running, canceled, failed and finished jobs](docs/img/jobs.png)

Built for on-site maintenance where the JobManager web port is not reachable from your laptop:
SSH into a cluster node and run `flinktop` there. It reads the same REST API the Flink Web
Dashboard uses, ships as a single binary, and only reads, so it never changes cluster state.

Supports Flink 2.0 and later. Tested against 2.0.0, 2.2.1 and 2.3.1.

What to look at when a job is slow, fails, or runs short of memory, and which Flink
settings to change then, is in the [troubleshooting guide](GUIDE.md).

## Usage

```bash
flinktop                                  # http://localhost:8081, refresh every 2s
flinktop --url http://jobmanager:8081 --interval 5
```

| Key | Action |
|---|---|
| `j` / `↓`, `k` / `↑` | Move selection |
| `Enter` / `l` / `→` | Open the selected job, node or log file |
| `Tab` | Switch between the Jobs and Cluster views, a job's sections, or a node's tabs |
| `1` to `4` | Jump to a job's section or a node's tab by number |
| `[` / `]` | Switch the tab of the panel under the vertex table |
| `PageUp` / `PageDown` | Scroll the panel under the vertex or exception table, or a page of text |
| `g` / `G` | Jump to the top or the end of a log or thread dump |
| `/`, `n` / `N` | Search a log or thread dump, ignoring the case of ASCII letters, then go to the next or previous match |
| `f` | Follow a log: reload it every refresh interval and stay at its end |
| `Esc` / `h` / `←` | Back one level; quits from the job list |
| `r` | Refresh now; in a node view, reload the open tab |
| `q` | Quit |

Cells that do not fit end in `…`. In a job, the panel under each table shows the selected
row in detail: for a vertex, its operator tree and the same fields as the Web Dashboard's
vertex Detail tab; for a checkpoint, its failure message and path, wrapped; for an
exception, its stack trace and the tasks that failed with it.

The vertex panel has more tabs, switched with `[` and `]`: the vertex's subtasks, the same
subtasks grouped by TaskManager, back pressure and watermark per subtask, user
accumulators, and a timeline of the states each subtask went through.

![A running job's vertices, with the selected vertex in the panel](docs/img/job-running.png)

The Cluster view lists the JobManager, then each TaskManager with its slots, CPU load,
heap and managed memory use, and last heartbeat; for a TaskManager, the panel shows its
address, hardware and memory layout. `Enter` opens a node's log, stdout, log files and
thread dump. A log larger than 16 MB shows its last 16 MB. When Flink logs to the console,
as it usually does in containers, there are no log files to show; read them with
`docker logs` or `kubectl logs`.

![Cluster view with the JobManager and two TaskManagers](docs/img/cluster.png)

![A TaskManager's log in the node view](docs/img/node-log.png)

## Build a portable Linux binary

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
```

The result has no runtime dependencies, so it can be copied to an air-gapped server with `scp`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

---

Apache Flink, Flink, and Apache are trademarks of The Apache Software Foundation.
This project is not affiliated with or endorsed by The Apache Software Foundation.
