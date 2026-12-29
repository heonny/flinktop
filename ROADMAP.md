# Roadmap

Goal: everything the Flink Web Dashboard can show, in the terminal, and advice on what to do
about it. The first target is every read-only view. Actions that change a cluster, such as
cancel, savepoint, rescale and submit, come after, behind an explicit opt-in.

Endpoints below were checked with GET against Flink 2.2.1. "Off on 2.2.1" means the
cluster answered but the feature is disabled by configuration there.

## Done in v0.1.0

| Web Dashboard | flinktop | REST |
|---|---|---|
| Overview: cluster summary | header line | `/overview`, `/config` |
| Running and completed jobs | Jobs view, one list, running first | `/jobs/overview` |
| Job › Overview: vertex list | Vertices section | `/jobs/:jid`, `.../subtasks/metrics` |
| Job › Overview › vertex Detail | panel under the vertex table | `/jobs/:jid`, its plan and vertices |
| Job › Checkpoints: overview, history, summary | Checkpoints section | `/jobs/:jid/checkpoints`, `.../config` |
| Job › Exceptions | Exceptions section | `/jobs/:jid/exceptions` |
| Task Managers: list | TaskManagers view, now the Cluster view | `/taskmanagers`, `/taskmanagers/:id/metrics` |

## M1: logs and thread dumps, done in v0.2.0

What someone on site reaches for first when a job misbehaves and port 8081 is closed.
The Cluster view lists the JobManager in its first row, then the TaskManagers. `Enter`
on any of them opens a node view with the tabs Log, Stdout, Log List and Thread Dump.

| Web Dashboard | REST | flinktop |
|---|---|---|
| Job Manager › Log List, Logs, Stdout | `/jobmanager/logs`, `/jobmanager/logs/:name`, `/jobmanager/log`, `/jobmanager/stdout` | node view of the JobManager row |
| Task Manager › Log List, Logs, Stdout | `/taskmanagers/:id/logs`, `.../logs/:name`, `.../log`, `.../stdout` | node view of a TaskManager row |
| Job Manager › Thread Dump | `/jobmanager/thread-dump` | Thread Dump tab; 0.3 MB on 2.2.1 |
| Task Manager › Thread Dump | `/taskmanagers/:id/thread-dump` | Thread Dump tab; 1.4 MB on 2.2.1 |

Log, Stdout and Thread Dump are text views with search and follow; Log List is a table
whose files open in the same text view. Flink sends a log whole, without
range requests, so flinktop reads it to the end and keeps the last 16 MB. When Flink runs
in containers and logs to the console, the log list is empty and `/log` answers 404 or
500, as on 2.2.1; the view says so and points to `docker logs` or `kubectl logs`.

## M2: vertex drill-down, done in v0.2.0

The vertex table stays as it is. The panel under it has tabs, switched with `[` and `]`,
holding what the Web Dashboard shows under a vertex. Checked against Flink 2.0.0 and 2.3.1.

| Panel tab | REST | Notes |
|---|---|---|
| Detail | `/jobs/:jid` | done in v0.1.0 |
| SubTasks | `/jobs/:jid/vertices/:vid` | status, host, records and bytes, current attempt number |
| TaskManagers | `/jobs/:jid/vertices/:vid/taskmanagers` | the vertex's subtasks grouped by TaskManager |
| BackPressure | `/jobs/:jid/vertices/:vid/backpressure` | level and ratios per subtask |
| Watermarks | `/jobs/:jid/vertices/:vid/watermarks` | per subtask; the ones holding event time back are marked |
| Accumulators | `/jobs/:jid/vertices/:vid/accumulators`, `.../subtasks/accumulators` | |
| Timeline | `/jobs/:jid/vertices/:vid/subtasktimes` | a bar per subtask, the vertex part of Job › Timeline |

Earlier attempts of a subtask, from `.../subtasks/:n/attempts/:a`, followed later in a tab of
their own: up to 32, the latest first. Flink 2.0 logs an error when asked for an attempt it no
longer has, so flinktop asks for each one only once. On 2.3.1 the
back pressure endpoint answers 500 for a failed vertex whose subtasks never ran; the tab
shows that error as it is.

## Diagnosis, done in v0.3.0

Not in the Web Dashboard: flinktop says where to look and what to do about it.

| Diagnosed | Where |
|---|---|
| Bottlenecks, back pressure and checkpoints | the open job |
| Exceptions by kind, and restart loops | the open job |
| Heap, metaspace, heartbeats and lost TaskManagers | the Cluster view |
| Current values next to the suggested settings, from `/jobmanager/config` | wherever a setting is suggested |
| All of a job's findings in one mark | the DIAG column of the Jobs view |

The request cost of the DIAG column, measured against Flink 2.2.1 with 30 jobs of 4 vertices:
one round is 242 requests and took 39 ms on the same machine, and 1.4 s and 7.6 s with 5 ms
and 30 ms added to each round trip. The JobManager's CPU use went from 5.5% to 7.7% of a
core with a round every 10 s. Time is the limit rather than load, so the check runs in a
thread of its own.

## M3: checkpoint and job details, done in v0.4.0

Checked against Flink 2.0.0, 2.2.1 and 2.3.1.

| Web Dashboard | REST | flinktop |
|---|---|---|
| Checkpoint › details per operator | `/jobs/:jid/checkpoints/details/:cid` | done: `Enter` on a checkpoint |
| Checkpoint › details per subtask | `.../details/:cid/subtasks/:vid` | done: panel under the operators |
| Checkpoints › Configuration, all fields | `/jobs/:jid/checkpoints/config` | done: `[` and `]` in the Checkpoints section |
| Job › Configuration | `/jobs/:jid/config` | done: Job section |
| Job › Accumulators | `/jobs/:jid/accumulators` | done: `[` and `]` in the Job section |

## M4: JobManager and TaskManager configuration and metrics, done in v0.5.0

Tabs of the node view, all searchable text. Checked against Flink 2.0.0, 2.2.1 and 2.3.1.

| Web Dashboard | REST | flinktop |
|---|---|---|
| Job Manager › Configuration | `/jobmanager/config` | Config tab |
| Job Manager › Environment | `/jobmanager/environment` | Env tab |
| Job Manager › Metrics | `/jobmanager/metrics` | Metrics tab |
| Task Manager › Metrics | `/taskmanagers/:id/metrics` | Metrics tab |

The Web Dashboard reads a TaskManager's metrics from `/taskmanagers/:id`, which answers with
zeros until Flink has collected them; `/taskmanagers/:id/metrics` leaves them out instead, so
flinktop can say that there are none yet. Flink 2.0.0 has no metric for open files.

## M5: metrics and graph, done in v0.6.0

Checked against Flink 2.0.0, 2.2.1 and 2.3.1, with the optional features on and off.

| Web Dashboard | REST | flinktop |
|---|---|---|
| vertex › Metrics: chosen metrics and charts | `/jobs/:jid/vertices/:vid/subtasks/metrics` | Metrics tab of the vertex panel: a filter on the names, and sparklines |
| Job › Overview: DAG graph | `/jobs/:jid` | Graph page of the Job section |
| vertex › FlameGraph | `/jobs/:jid/vertices/:vid/flamegraph` | FlameGraph tab of the vertex panel; needs `rest.flamegraph.enabled` |
| Profiler results list for JM and TM | `/jobmanager/profiler`, `/taskmanagers/:id/profiler` | under the log list; needs `rest.profiling.enabled` |
| Submit New Job: uploaded jars | `/jars` | end of the JobManager's Env tab |
| Job resource requirements | `/jobs/:jid/resource-requirements` | Configuration page of the Job section |

The history of a metric is kept only while its tab is open, since the REST API knows current
values alone. Flink answers a request for resource requirements with an error, and logs it on
the JobManager, unless the job runs on the adaptive scheduler. flinktop therefore asks only
when the cluster is configured with it and the job has not ended.

The Data Skew view, from `skew` among the aggregations of `.../subtasks/metrics`, followed
later as the last page of the Job section.

## Across all milestones, done in v0.7.0

- Dates and times in the cluster's time zone, from `timezone-offset` in `/config`, next to the
  relative ones.
- HTTPS for clusters with `security.ssl.rest.enabled`, through rustls, so the musl binary
  stays static. Also with client certificates.
- A message for the features a cluster has disabled, instead of an error.
- CI opens every screen against Flink 1.20, 2.0, 2.1, 2.2 and 2.3, and against 2.3 over
  HTTPS.

## Actions that change a cluster

Done in v0.10.0. Behind `--allow-actions`, each with a typed confirmation. The [design](docs/design/actions.ko.md),
in Korean, holds the safety requirements and what was measured. They came one stage at a time:

1. Trigger a checkpoint, with everything that keeps an action from going wrong.
2. Take a savepoint.
3. Stop with savepoint.
4. Cancel a job.
5. Rescale, for the Adaptive Scheduler.

Not planned: submitting and deleting jars, shutting down the cluster, deleting savepoints.

## Analysis: what is wrong and what to do first

Done in v0.11.0. The Web Dashboard shows numbers and leaves it to the reader to know which ones are
bad. flinktop says so soon after it starts, to someone who does not know Flink well.

- **A third view, Analysis,** beside Jobs and Cluster. It lists the problems of all jobs and nodes,
  the most severe first. flinktop still opens on the job list. The view's name carries the number
  of problems, or `…` while some job or node has not been checked.
- **It starts with flinktop, not with the view.** It runs in the background, as the DIAG column
  did before, so that the time a bottleneck, 20 seconds, a late heartbeat, 30, or a full heap, 60,
  takes to confirm passes while someone reads the job list. Jobs that are down or restarting are
  checked first.
- **A start screen while the first checks run.** The name of flinktop, and a bar over what is being
  read: the cluster, its nodes, and its jobs. It gives way to the job list as soon as these are
  read, after 3 seconds at the latest, or at any key, and the rest goes on in the background. If
  the cluster cannot be reached, it says so there.
- **In plain words.** Each problem says what is wrong, what it means for the job, and what to do
  first. Flink's own terms follow, so that they can be searched for.
- **What happened before the start counts too.** Flink still knows the failures of the last hour,
  failed checkpoints and failed jobs, so these need no waiting. flinktop does not run in the
  background, so it cannot know of a TaskManager lost before the start unless a job failed over it.
- **It says what it does not know yet,** and never that all is well before everything is checked.
- **What costs more runs on request,** with `a`, for the chosen problem: searching the logs around a
  failure, or looking at what the busiest subtask is doing. It shows each step, a progress bar where
  the size is known, and the time spent. `Esc` stops it and keeps what was found.

## To 1.0.0

1.0.0 says that flinktop can be relied on. Until each of these holds, releases stay at 0.x:

1. **It is better than the Web Dashboard when something is wrong.** For each kind of problem in
   Diagnosis, caused on purpose in a test cluster, Analysis names it and the first step:
   within 10 seconds of the start if Flink knows of it already, else within the time to confirm
   it. People who are no Flink experts can say from that view what is wrong and what they would do.

   Measured on 2026-12-29 with Flink 1.20.0, 2.0 and 2.3 for 19 kinds of problem: what Flink knew
   already showed within about 1 second, a bottleneck after 23 to 25, a silent TaskManager after 28
   to 31, and a full heap after 63 to 71. For a job that has just started it can take about 20
   seconds longer, until Flink has its first metrics. A TaskManager that runs out of metaspace can
   go down before it reports why; then the job shows a lost TaskManager. Still open: whether people
   who are no experts understand it. `tools/measure-analysis.py` repeats the measurements.
2. **Failures of actions are measured.** What the design still lists as not checked and can
   mislead someone about the state of a job: a rescale over a running savepoint, a stop or
   rescale while the JobManager or a TaskManager goes down, and a cluster on Kubernetes that
   shuts down with its job behind a proxy.

   Measured on 2026-12-29 with Flink 1.20.0, 2.0 and 2.3, on Kubernetes with 2.3 only. Two things
   misled and are fixed: the report left the screen when the job was gone or started again, and a
   stop on 1.20.0 and 2.0 went on as running after all tasks had failed. The
   [design](docs/design/actions.ko.md) lists each case.
3. **Large clusters are measured.** Time, memory and the load on the JobManager with 100 jobs,
   100 TaskManagers and a vertex of 1,000 subtasks.

   Measured on 2026-12-29 with Flink 2.3 and 1.20.0 by `tools/measure-large.py`, with all
   TaskManagers in one JVM. The round trip was the limit: with 30 ms added to each, 100 jobs were
   not all checked after a minute, and are now after 4 s, with 8 requests at a time. flinktop took
   17 MB at most. The JobManager's CPU use went from about 10% to about 20% of a core, and to 60%
   in the first minute after it started. Views opened within 0.6 s.
4. **It has proved itself on real clusters.** Four weeks of use on at least two that are not
   test clusters, without a wrong diagnosis or a wrong report of an action left open. Neither has
   to be on Kubernetes, as the maintainer has no such cluster; README says how far that is tested.
5. **What stays stable is written down.** From 1.0.0 on, options, keys and exit codes change only
   in a major release. README says which Flink versions are supported, and when one is dropped.

   Written on 2026-12-29, in README under [What stays stable](README.md#what-stays-stable). It
   takes effect with 1.0.0.

In that order: the first three may change how flinktop behaves, which the use on real clusters
should then cover.

After 1.0.0, if someone needs it: user names and passwords for a proxy in front of Flink,
binaries for macOS on Intel, and packages for Homebrew or crates.io.
