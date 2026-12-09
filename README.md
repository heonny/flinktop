# flinktop

Terminal UI monitor for Apache Flink clusters.

Built for on-site maintenance where the JobManager web port is not reachable from your laptop:
SSH into a cluster node and run `flinktop` there. It reads the same REST API the Flink Web
Dashboard uses, ships as a single binary, and only reads (it never changes cluster state).

Supports Flink 2.0 and later. Tested against 2.0.0, 2.2.1 and 2.3.1.

## Usage

```bash
flinktop                                  # http://localhost:8081, refresh every 2s
flinktop --url http://jobmanager:8081 --interval 5
```

| Key | Action |
|---|---|
| `j` / `↓`, `k` / `↑` | Move selection |
| `Enter` / `l` / `→` | Open the selected job |
| `Tab` | Switch between the Jobs and TaskManagers views, or between a job's sections |
| `1`, `2`, `3` | Jump to a job's Vertices, Checkpoints or Exceptions section |
| `PageUp` / `PageDown` | Scroll the panel under the vertex or exception table |
| `Esc` / `h` / `←` | Back to the job list (quits from the job list) |
| `r` | Refresh now |
| `q` | Quit |

Cells that do not fit end in `…`. In a job, the panel under each table shows the selected
row in detail: for a vertex, its operator tree and the same fields as the Web Dashboard's
vertex Detail tab; for a checkpoint, its failure message and path, wrapped; for an
exception, its stack trace and the tasks that failed with it.

The TaskManagers view lists each TaskManager with its slots, CPU load, heap and managed
memory use, and last heartbeat; the panel shows its address, hardware and memory layout.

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
