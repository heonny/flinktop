# Changelog

What changed for users in each release. Versions follow
[Semantic Versioning](https://semver.org/); before 1.0, a minor release may change keys,
options and whatever else README lists as stable from then on.

## 0.16.0 - 2026-12-30

### Added

- The job graph as cards: one for each vertex with its state, parallelism, BUSY and BP, a column
  for each stage of the flow, and lines that name how the records are distributed. The cause of a
  bottleneck and the vertices that wait for it stand out by the color of their frame. The arrows or
  `h` `j` `k` `l` move between the cards, the panel under them shows the selected vertex, and
  `Enter` opens it in the Vertices section. A map shows the whole of a graph larger than the screen.
  While records flow, a bold piece moves along each line, in green, yellow or red by the back
  pressure and busy time at its ends; `f` stops it.
- `g` in a job opens the graph on the vertex that is selected.
- The mouse: a click goes to a tab, selects a row, a card of the graph or a dot on its map, and
  opens what is selected already; the wheel moves the selection or scrolls. The actions take keys
  only. `M` leaves the mouse to the terminal, to select text and scroll as before.
- The Metrics tab of a vertex can show all its metrics, as the third choice of `m` after the usual
  and the custom ones. The line under the tab names the three and marks the one that is on.

### Changed

- A job opens on its graph, where it opened on the Vertices section before. `1` or `Enter` on a
  card leads to the vertices.
- A filter in the Metrics tab narrows the metrics down while it is typed, and keeps those that
  have every word of it in their name. Enter keeps it and Esc undoes it. Before, it applied on
  Enter only and looked for the whole text.
- A filter or `m` in the Metrics tab reaches every metric that matches, where it showed the first
  30 before. The values load for the rows on screen.
- Esc in the Metrics tab goes back to the usual metrics first, and leaves the job when they are
  shown.
- The Graph page of the Job section shows the cards first. `m` switches to the list that it showed
  before, which also appears where the cards do not fit.

## 0.15.0 - 2026-12-30

### Added

- `m` in the Metrics tab of a vertex shows only custom metrics, those that the job registers in its
  own code, without having to know their names.

### Changed

- The history of a metric shows how it moves, where nearly every chart was a full bar before. It
  runs between the lowest and the highest value, which the new RANGE column tells, and a counter
  is drawn as its rise per second. Each bar stands for one time that Flink collected, 10 seconds
  by default, so the chart reaches further back.

## 0.14.1 - 2026-12-29

### Fixed

- The Metrics tab of a vertex shows the sum over all subtasks for counters that a job registers
  itself. It showed only the value of the highest subtask, which is easily read as the total.

## 0.14.0 - 2026-12-29

### Added

- The version stands at the right end of the bottom line, where the keys leave room for it.
- README says what stays stable from 1.0.0 on: options, keys, exit codes and Flink versions.

### Fixed

- Without a terminal, as under cron, flinktop says that it needs one and exits with 1. It crashed
  with 101.

## 0.13.0 - 2026-12-29

### Changed

- When a savepoint for stopping is there but the job is no longer seen, the report says that a
  cluster in application mode shuts down with its job.
- Up to 8 requests go to Flink at the same time where flinktop reads all jobs or all TaskManagers.
  With 100 jobs at a 30 ms round trip, checking them all takes about 4 s instead of over a minute.
- `PageUp` and `PageDown` move by the height of the panel instead of 5 lines.

### Fixed

- What became of an action stays on screen when the JobManager goes down, and the job is gone or
  was started again. The report disappeared just then.
- A stop says when the tasks of the job have failed meanwhile. With the Adaptive Scheduler, Flink
  1.20 and 2.0 go on saying that the job runs and stops until the savepoint times out.

## 0.12.0 - 2026-12-29

### Added

- Flink 1.20 is supported.

### Changed

- For checkpoints that failed without timing out, and for a job that failed over them, Analysis now
  says first to look for the reason in the log with `a`, as Flink's own message often leaves it out.
- For a TaskManager that disappeared, it says first to find out whether that was on purpose.

### Fixed

- A state backend set by its old name `state.backend` is no longer shown as missing from the
  cluster's configuration, nor suggested again.

## 0.11.0 - 2026-12-28

### Added

- An Analysis view, after Jobs and Cluster: the problems of all jobs and nodes, the most severe
  first, with what each means for the job and what to do first. Its name shows how many there are.
- `a` in the Analysis view looks for the cause of a problem in the logs around it, or in what the
  busiest subtask is doing, and shows how far it is. `Esc` stops it.
- A start screen with the progress of the first checks, for 3 seconds at the most. Any key skips it.
- `Shift+Tab` goes to the previous view.

### Fixed

- A user name and password in `--url` no longer show in errors about logs, thread dumps and flame
  graphs.

### Changed

- Nodes are checked in every view, and jobs also while the Cluster view is open. Before, a late
  heartbeat or a full heap showed only after a while in the Cluster view.
- `Tab` in the Cluster view goes to Analysis instead of back to Jobs. `Esc` still goes to Jobs,
  or back to Analysis if the node was opened from there.

## 0.10.0 - 2026-12-28

### Added

- With `--allow-actions`, `x` in a job also takes a savepoint, in the directory the cluster is
  configured with, changes the parallelism of a running job where the cluster uses the Adaptive
  Scheduler, stops the job with a savepoint, or cancels it without one.

## 0.9.1 - 2026-12-28

### Added

- `Shift+Tab` in a job goes to the previous section.

## 0.9.0 - 2026-12-26

### Added

- `--allow-actions`, off by default, and with it the first action that changes a cluster:
  `x` in a job triggers a checkpoint, after a typed confirmation.

### Fixed

- A user name and password in `--url` no longer appear on the screen.

## 0.8.0 - 2026-12-26

### Added

- A Data Skew page in the Job section: how unevenly each vertex's subtasks receive records,
  the most uneven first.
- An Attempts tab for the selected vertex: when and where its subtasks ran before they were
  restarted.

## 0.7.0 - 2026-12-26

### Added

- HTTPS, with `--ca-cert` for a cluster's own certificate authority, `--client-cert` and
  `--client-key` for clusters that authenticate clients, and `--insecure`.
- The date and time in the cluster's time zone for checkpoints, exceptions, vertices and log
  files.
- The log list says when profiling is off, and the BackPressure tab why Flink has no sample
  for a vertex that never ran.

### Changed

- Building from source needs a C compiler, and the binary grew by about 4 MB, both for TLS.

## 0.6.0 - 2026-12-26

### Added

- A Metrics tab for the selected vertex: the usual metrics, or those whose names contain
  what you type after `/`, with sparklines.
- A FlameGraph tab for the selected vertex, for clusters with `rest.flamegraph.enabled`.
- The job graph, on the third page of the Job section.
- The parallelism the adaptive scheduler may choose, in the job's configuration.
- Sparklines of memory, garbage collection and CPU in a node's Metrics tab.
- Uploaded jars in the JobManager's Env tab, and profiler runs under a node's log list.

## 0.5.0 - 2026-12-26

### Added

- A Metrics tab for every node: memory, garbage collection, CPU, threads and open files,
  reloaded every refresh interval.
- Config and Env tabs for the JobManager: its options, and its JVM version, options and
  classpath, all searchable.

### Changed

- The tabs of a node move closer together when the terminal is too narrow for them.

## 0.4.0 - 2026-12-26

### Added

- `Enter` on a checkpoint opens its details: acknowledgements, duration and size per
  operator, and start delay, alignment, sync and async time per subtask.
- `[` and `]` in the Checkpoints section show the job's whole checkpoint configuration.
- A Job section, on `5`, with the job's execution configuration, user parameters and user
  accumulators.

## 0.3.0 - 2026-12-26

### Added

- Diagnosis of jobs by fixed rules: bottlenecks, back pressure, slow and failing
  checkpoints, kinds of `OutOfMemoryError`, restart loops, lost TaskManagers and other
  failures. A new Diagnosis section, on `4`, gives the evidence, what to do and which Flink
  settings to consider, and a line under the job's name states the most severe problem.
- Diagnosis of nodes in the Cluster view: a heap that stays full, a full metaspace,
  heartbeats that stop, and TaskManagers that disappear.
- The current value of each suggested setting.
- A DIAG column in the Jobs view that marks the jobs with a problem.
- `--lang ko` shows the diagnosis in Korean.

### Changed

- `4` and `Tab` in a job also reach the Diagnosis section.
- Once a bottleneck is found, the vertices waiting for it are toned down, so that only the
  cause stands out in red.
- `PageUp` and `PageDown` scroll the panel of the Cluster view.

### Fixed

- A source without a busy time, which Flink reports as `NaN`, lost its back pressure and
  throughput as well.
- The Checkpoints section of a batch job showed an HTTP 404 error instead of saying that
  checkpointing is not enabled.

## 0.2.1 - 2026-12-10

### Fixed

- The panel under the vertex table keeps one height in every tab.

## 0.2.0 - 2026-12-10

### Added

- Logs, stdout, log files and thread dumps of the JobManager and the TaskManagers, with
  search and follow.
- Tabs in the panel under the vertex table: SubTasks, TaskManagers, BackPressure,
  Watermarks, Accumulators and Timeline.
- A troubleshooting guide, and the README and the guide in Korean.

### Changed

- The TaskManagers view became the Cluster view, with the JobManager in its first row.

## 0.1.0 - 2026-12-09

First release: jobs, vertices, checkpoints, exceptions and TaskManagers.
