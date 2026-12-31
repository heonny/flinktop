# Troubleshooting Flink with flinktop

[한국어](GUIDE.ko.md)

This guide is for whoever is on call when a Flink job misbehaves. Each section starts
from a symptom, says which flinktop screen to open and what to read there, and ends with
the Flink settings worth changing once the cause is clear. How to run flinktop and the
full key list are in the [README](README.md).

Unless you start it with `--allow-actions`, flinktop only reads. Every change of a setting below
is made in Flink itself: in the job's code, or in `conf/config.yaml` on the cluster, which needs a
restart of the processes it applies to. Flink 1.20 reads `conf/flink-conf.yaml` instead if that
file exists.
Change one setting at a time, then watch the same screen again to see whether it helped.

## Start here: a 30-second check

0. Not sure where to look? Press `Tab` until **Analysis** opens. It lists what is wrong, the
   worst first, with what to do first, and `a` searches the logs and threads for the cause. The
   steps below are for looking yourself.

   ![Analysis: the problems, the worst first, and what to do about the selected one](docs/img/analysis.png)

1. Read the header line. `slots N/M free` tells whether there is room to add parallelism,
   and the job counts show at a glance whether anything has failed.
2. In the Jobs view, look at DIAG first: `●` marks the jobs with a problem. Then look at
   STATE. RESTARTING or FAILING means the job is recovering from a failure right now; the
   Exceptions section shows how often that happened. DURATION counts from when the job
   was submitted and does not reset on a restart.
3. Press `Enter` on the job. It opens on its graph, which shows the whole flow and marks a
   bottleneck by color. The Vertices section, on `1`, answers "is it slow?", Checkpoints
   answers "is state safe?", and Exceptions answers "why did it fail or restart?".
   While the job runs, the line under its name shows the most severe problem flinktop
   found, and Diagnosis, on `4`, explains it. For a failed job it explains the failure.
   The rules follow the sections below.
4. Press `Tab` from the Jobs view to reach the Cluster view. It answers "is a machine in
   trouble?" through CPU, heap and heartbeat per TaskManager. The line above the table
   names the most severe memory or heartbeat problem, and `●` marks the nodes that have
   one; select a marked node to read what to do.

## The job is slow or falls behind

Open the job's **Vertices** section. Each row is one vertex of the job graph, in the
order data flows through it.

| Column | Meaning in flinktop |
|---|---|
| BUSY | Share of time the vertex spends processing, from `busyTimeMsPerSecond`. The worst subtask is shown, because one hot subtask is enough to slow the job. Yellow from 50%, red from 80%. |
| BP | Share of time the vertex waits because the next vertex cannot accept more data, from `backPressuredTimeMsPerSecond`. Also the worst subtask. Yellow above 10%, red above 50%, the grading Flink's own back pressure docs use. |
| IN/s, OUT/s | Records per second, summed over all subtasks. |
| PAR | Current parallelism. The panel also shows Max Parallelism. |

How to find the bottleneck:

| What you see | What it means | What to do |
|---|---|---|
| A vertex with high BUSY and low BP, and the vertices before it show high BP | That vertex is the bottleneck: it works all the time, and everything upstream waits for it. | Raise its parallelism, or make its work cheaper. |
| High BP all the way back to the source, and the last vertex has high BUSY | The sink is the bottleneck, often an external system such as a database or a Kafka topic. | Check the external system first. Raising sink parallelism helps only if the external system can take more writes. |
| Every vertex has low BUSY and low BP, but OUT/s of the source is lower than expected | The job is not the limit. The source has nothing more to read, or reads slowly. | Check the source: Kafka partition count and lag, or the upstream producer. More parallelism than source partitions leaves subtasks idle. |
| BUSY is high but IN/s is small compared with similar vertices | Probably data skew: BUSY shows the worst subtask, so one hot key can keep one subtask at 100% while the rest idle. | Open **Data Skew**, the last page of the job's Job section on `5`: it lists the most uneven vertices first, with the records of the busiest subtask next to the average. Raising parallelism does not help skew. Press `]` until the panel shows **BackPressure**, which lists BUSY per subtask, and fix the key distribution in the job. |

Here vertex 2 is the bottleneck: it is busy all the time, and the source before it waits.

![Vertex 2 has BUSY 100%, and vertex 1 before it a high BP](docs/img/job-running.png)

In a job with branches, press `g` for the graph. It shows which vertices feed the bottleneck:
its card has a red or yellow frame, and the cards that wait for it a yellow one. The lines between
them name how the records are distributed, so a `HASH` into a busy vertex points to the key to
check for skew. `Enter` opens the selected card in the Vertices section.

### The names on the lines of the graph

A name on a line says how Flink distributes the records of a vertex among the subtasks of the
next one. It is part of the job graph and does not change while the job runs, so it is on screen
all the time. What shows that records flow is the piece that moves along the line.

| On the line | Flink's name | Which subtask gets a record | What it means when a job is slow |
|---|---|---|---|
| `FWD` | FORWARD | The one with the same number. Both vertices have the same parallelism. | A slow subtask holds back exactly the one before it. |
| `REBAL` | REBALANCE | Each in turn, over all subtasks of the next vertex. Flink chooses it where two vertices differ in parallelism and the job names no other way. | It evens out an uneven input, so skew after it has another cause. |
| `RESCALE` | RESCALE | Each in turn, but only among the part of the subtasks that belongs to the sender. | An uneven input stays uneven after it. |
| `HASH` | HASH | The one that the key of the record belongs to, after a `keyBy`. | The place to look for skew: a key with many records keeps one subtask busy. Open **Data Skew**. |
| `BCAST` | BROADCAST | All of them: each gets its own copy. | It is meant for a small stream that every subtask needs, such as rules or settings. A large stream costs its size times the parallelism. |

Flink's other ways, such as `GLOBAL`, `SHUFFLE` and `CUSTOM`, appear under the name Flink gives
them.

### `REBAL` is not a Kafka rebalance

`REBAL` is about the records between two vertices. Which subtask of a Kafka source reads which
partition is decided inside the source vertex, and no line of the graph shows it.

Flink's `KafkaSource` does not leave that to the consumer group, as a plain Kafka consumer does.
Its enumerator hands the partitions to the source subtasks in turn, and the group id only names
the offsets that it commits. Kafka therefore never rebalances the group of a Flink job, and
nothing pauses for it.

What the number of partitions does to the source:

| Partitions and parallelism | What happens | Where flinktop shows it |
|---|---|---|
| Fewer partitions than parallelism | The subtasks that get no partition read nothing. | The **SubTasks** tab of the source: subtasks whose REC OUT stays at 0. |
| More partitions than parallelism | A subtask reads several. Partitions of different size make the subtasks uneven. | **Data Skew**, and the SubTasks tab of the source. A `REBAL` after the source, where the graph has one, evens it out for the next vertex. |
| Partitions added while the job runs | The source finds them at an interval, `partition.discovery.interval.ms`, which Flink's Kafka connector documents as 5 minutes by default. It hands the new ones out, and the others stay where they are. | The **Metrics** tab of the source: the filter `partition currentOffset` gets a row for each new partition. |

flinktop has no screen that says which subtask reads which partition. The Metrics tab lists the
partitions that the source reads: press `/` and type `partition currentOffset` for the offset
that each has reached, or `partition committedOffset` for the one last committed.

To see what a bottleneck spends its time on, select it in the Analysis view and press `a`. It says
what the thread of the busiest subtask is doing, such as computing or waiting for an external
system, and names the line of code where it finds one.

![The result: it waits in the job's own code, with the line](docs/img/investigation.png)

The panel under the vertex table answers the per-subtask questions. `[` and `]` switch
its tabs for the selected vertex:

| Tab | What it answers |
|---|---|
| SubTasks | Which subtask handled how many records and bytes, on which host, and in which attempt. The attempt number is the one in Flink's task names, such as `#0` in `Source (1/2)#0`. |
| Attempts | Whether subtasks were restarted, when an earlier attempt started, how long it ran and on which host, for the latest 32. Attempts that always end on one host point to that machine. |
| TaskManagers | Which TaskManager runs how many of the vertex's subtasks, with their traffic summed. The TASKMANAGER column is the id the Cluster view lists, where you open its logs. |
| BackPressure | Which subtask is hot: back pressured, idle and busy share per subtask, and Flink's level. Flink has no sample for a vertex that is not running. |
| Watermarks | Whether event time advances. A subtask is marked when it has the lowest watermark, or none while the others have one; it holds back whatever reads from this vertex. A source has no input watermark, so its tab is empty. |
| Accumulators | User accumulators, for the vertex and per subtask. |
| Timeline | When each subtask entered each state, as a bar, and how long it took from CREATED to RUNNING. |
| Metrics | How a metric moves over time, such as `pendingRecords`, how far a Kafka source is behind. Press `/` and type words of a name: the metrics that have all of them appear as you type. `m` goes on to the custom ones, which your job registers itself, and then to all of them. Flink does not mark them, so flinktop leaves out the names it knows as Flink's; those of a less common connector may remain, and one of yours that is named like Flink's is missing. MAX is the highest subtask, SUM all of them. SUM is `-` where the name speaks of something that does not add up, such as a time, a share or a `...Rate`. Counts per second are summed. HISTORY gets a new bar each time Flink collects, every 10 seconds by default, and RANGE says what its lowest and highest bar stand for. A counter that only rises is drawn as its rise per second, marked `/s`, which takes about 20 seconds to appear. |
| FlameGraph | Which code keeps a busy vertex busy. Follow the widest bars down to the bold rows, which are your own code. |

![The Metrics tab after m: four metrics that the job registers itself, and how they moved](docs/img/metrics.png)

Before raising parallelism, check two limits that flinktop shows:

- **Free slots** in the header. A job cannot use more slots than the cluster has free.
- **Max Parallelism** in the vertex panel. Parallelism cannot go above it, and changing
  max parallelism later breaks restoring keyed state from an existing savepoint.

Settings to consider:

| Setting | When |
|---|---|
| `parallelism.default`, or `setParallelism` on the operator in code | The bottleneck vertex needs more parallel instances. |
| `taskmanager.numberOfTaskSlots`, or more TaskManagers | The header shows no free slots. More slots per TaskManager share its memory and CPU, so check the Cluster view's CPU column first. |
| `pipeline.max-parallelism` | Set it once, high enough for future growth, before the job's first savepoint. |
| `taskmanager.network.memory.buffer-debloat.enabled` | Back pressure makes checkpoints slow because many buffers are in flight. See the next section. |

## Checkpoints fail or take too long

Open the job's **Checkpoints** section. The summary at the top shows the counts of
completed and failed checkpoints, the configured interval and timeout, whether unaligned
checkpoints are on, the tolerated failures, and the average and maximum duration and
size. The table below lists recent checkpoints; select a failed one to read its failure
message in the panel.

Press `Enter` on a slow or failed checkpoint to see where the time went:

- **ACKED** in red marks the operators the checkpoint failed waiting for. When it
  expired, the first of them in the list is where the barriers got stuck, so look at its
  BUSY and BP. Otherwise the failure message and that TaskManager's log say more.
- **DELAY** is how long a subtask waited for the first barrier. When it makes up most of
  DURATION, the time was lost before this operator took its snapshot: the barrier waited
  behind queued records, or an operator before it was slow to pass it on.
- **ALIGN** is the wait for the barriers of the other inputs, and **SYNC** and **ASYNC** are
  the time spent taking the snapshot and storing it. A long ASYNC with a large SIZE points
  to the state's size or slow storage.

![A failed checkpoint: vertices 2 and 3 never acknowledged it](docs/img/checkpoint.png)

Flink keeps only the last `web.checkpoints.history` checkpoints, 10 by default. flinktop
keeps what it has already read of an open checkpoint, but cannot load more of it once Flink
has dropped it.

| What you see | What it means | What to do |
|---|---|---|
| Failures whose message says the checkpoint expired, and the maximum duration is near the timeout | The checkpoint could not finish in time. Under back pressure, barriers wait behind buffered data. | Fix the back pressure first, as above. Then consider unaligned checkpoints, or a longer timeout. |
| Duration grows together with BP in the Vertices section | Same cause: alignment waits for barriers stuck behind in-flight data. | `execution.checkpointing.unaligned.enabled: true` lets barriers overtake data. With `execution.checkpointing.aligned-checkpoint-timeout`, a checkpoint starts aligned and switches to unaligned only when alignment takes longer than that. Unaligned checkpoints need exactly once mode and at most one concurrent checkpoint. |
| Size grows steadily from checkpoint to checkpoint | State keeps growing. Usually keys are never cleaned up. | Add state TTL in the job's code. For large state, use RocksDB with incremental checkpoints so each checkpoint uploads only what changed. A running job switches state backend only by restoring from a savepoint in the canonical format, which `flink savepoint` takes by default, and RocksDB reads and writes state more slowly than the heap. |
| Checkpoints start one right after another and the job slows down | The interval is shorter than a checkpoint takes, so the job is always checkpointing. | Raise `execution.checkpointing.interval`, or set `execution.checkpointing.min-pause` so the job gets time to work between checkpoints. |
| The job restarts after a few failed checkpoints | More checkpoints failed than `tolerable failures` in the summary allows. | Fix the cause above. Raising `execution.checkpointing.tolerable-failed-checkpoints` only hides it. |

Settings to consider:

| Setting | Effect |
|---|---|
| `execution.checkpointing.interval` | Time between checkpoints. |
| `execution.checkpointing.timeout` | How long a checkpoint may take before it fails. |
| `execution.checkpointing.min-pause` | Minimum time between the end of one checkpoint and the start of the next. |
| `execution.checkpointing.unaligned.enabled` | Unaligned checkpoints, which stay fast under back pressure but store in-flight data. |
| `execution.checkpointing.aligned-checkpoint-timeout` | Start aligned, and switch to unaligned after this long. Takes effect only with unaligned checkpoints enabled. |
| `state.backend.type: rocksdb` with `execution.checkpointing.incremental: true` | State on disk instead of the heap, and checkpoints that upload only changes. Switch through a canonical savepoint. |
| `taskmanager.network.memory.buffer-debloat.enabled` | Shrinks in-flight buffers under back pressure, so aligned checkpoints have less data to wait for. |

## A job fails or keeps restarting

Open the job's **Exceptions** section. It lists failures newest first, with the task and
the TaskManager where each happened. Select one to read the full stack trace, its failure
labels, and other tasks that failed at the same time in yellow.

![The same failure after every restart, with its stack trace](docs/img/exceptions.png)

1. Read the first exception and its stack trace. The root cause is usually at the bottom,
   in the last `Caused by`.
2. Note the LOCATION. If failures always come from the same TaskManager, the machine is
   suspect, not the job. Go to the Cluster view and check that TaskManager. With the Adaptive
   Scheduler, Flink may not say where a task failed: TASK is then `(global failure)` and
   LOCATION is `-`, and the stack trace has to do.
3. Open that TaskManager's **Log** tab, press `/`, and search for the exception's class
   name or for `ERROR` to see what happened just before it.

| Exception in the stack trace | Likely cause | Setting to change |
|---|---|---|
| `OutOfMemoryError: Java heap space` | The task heap is too small for the job's objects or state. | `taskmanager.memory.task.heap.size`, or `taskmanager.memory.process.size` to grow everything. |
| `OutOfMemoryError: Metaspace` | Too many classes loaded, often after many restarts or job submissions in a session cluster. | `taskmanager.memory.jvm-metaspace.size`. |
| `OutOfMemoryError: Direct buffer memory` | User code or a connector uses more direct memory than reserved. | `taskmanager.memory.task.off-heap.size`. |
| `Insufficient number of network buffers` | Too little network memory for the number of channels, typically after raising parallelism. | `taskmanager.memory.network.fraction`, `taskmanager.memory.network.min`, `taskmanager.memory.network.max`. |
| `OutOfMemoryError: unable to create native thread` | The process limit of the machine or container is reached, often because of clients that are created again and again and never closed. | No Flink setting. Close the clients, or raise the limit, such as `ulimit -u`. |
| `NoResourceAvailableException` | Fewer free slots than the job needs, for example after a TaskManager was lost. | Bring the TaskManager back or add one, or lower the parallelism. |
| A connection or timeout error from an external system | The source or sink system was unavailable. | Fix the external system. A restart strategy with backoff gives it time to recover. |
| The same exception again right after every restart | A bad record or bad configuration that a restart cannot fix. | Fix the job or the input. Restarting will not help. |

The restart strategy decides how often and how fast Flink restarts a failed job. With
checkpointing on and no strategy configured, Flink already uses `exponential-delay`, which
waits longer after each failure so that a flapping external system is not hammered.
`restart-strategy.exponential-delay.max-backoff` caps that wait. Without checkpointing, the
default is not to restart at all.

## A TaskManager is short of memory or its process dies

Open the **Cluster** view.

| What you see | What it means | What to do |
|---|---|---|
| HEAP stays above about 90% and does not drop | The heap is too small, and garbage collection cannot free enough. A heap OOM can follow. | Raise `taskmanager.memory.task.heap.size` or `taskmanager.memory.process.size`. |
| HEAP rises and falls in a saw-tooth | Normal garbage collection. | Nothing. |
| MANAGED MEMORY shows `0 B` used of a large total | The job does not use managed memory. With the hashmap state backend, streaming jobs use little or none. | Lower `taskmanager.memory.managed.fraction`. When `taskmanager.memory.task.heap.size` is not set, the freed memory goes to the task heap, where hashmap state lives; when it is set, total Flink memory shrinks instead. Batch jobs and Python functions also use managed memory. Keep it if you use RocksDB, which uses managed memory for its caches and write buffers. |
| The TaskManager disappears and comes back with a new id, with no Java OOM in its log | The operating system or container runtime killed the process for using more memory than its limit, usually native memory outside the heap. | Raise `taskmanager.memory.jvm-overhead.fraction` or `taskmanager.memory.jvm-overhead.max`, or give the container more memory and raise `taskmanager.memory.process.size` to match. |
| CPU near 100% on one TaskManager while others idle | Its slots run the busiest subtasks, or skewed data lands there. | Compare with the Vertices section and see the skew row above. |

Press `Enter` on a node and open its **Metrics** tab for the figures behind this. LOAD under
Garbage collection is the share of time spent collecting: a heap that stays full together
with a LOAD above a few percent slows the job down. Direct and Network memory help to tell
which part outside the heap is growing.

The panel under a TaskManager shows how Flink split its memory: framework and task heap,
off-heap, network, managed, metaspace and overhead. Use it to check what a change to
`taskmanager.memory.process.size` actually gave each part.

## A TaskManager is lost or its heartbeat is late

In the **Cluster** view, HEARTBEAT shows how long ago each TaskManager last reported.
It normally stays within about one `heartbeat.interval`.

1. If one TaskManager's HEARTBEAT keeps growing, it is paused or unreachable. Long garbage
   collection pauses are the common cause, so check its HEAP first.
2. Open its **Log** tab and search for `heartbeat` or `timed out`. On the JobManager's
   log, the same search shows when it gave up on that TaskManager.
3. If the cause is long garbage collection, fix the memory first. Raising
   `heartbeat.timeout` only makes Flink wait longer before it notices a TaskManager that
   really died.

## A job runs but makes no progress

In the Vertices section, IN/s and OUT/s stay at 0 while the job is RUNNING, or a
checkpoint never completes.

The graph shows where the flow stops: a piece moves along a line only while records leave the
vertex before it. Follow the lines from the source to the first one without a piece, unless
the flow was switched off with `f`.

1. In the Cluster view, open the TaskManager that runs the stuck vertex, then its
   **Thread Dump** tab.
2. Press `/` and search for the vertex name. Task threads are named after the vertex,
   followed by the subtask number and parallelism and an attempt number, such as
   `(1/2)#0`.
3. Read that thread's state and top frames:
   - `RUNNABLE` in your own code: the code is busy, perhaps in an endless loop or a slow
     call.
   - `BLOCKED` or `WAITING` on a lock: another thread holds it. Search the dump for the
     lock's address to find the holder.
   - `WAITING` in `TaskMailboxImpl.take`: the task has nothing it can do right now. If
     the vertex's BP is high, it waits for room downstream, so look at the next vertex.
     Otherwise it waits for input from upstream.
   - `WAITING` in `LocalBufferPool`: the task waits for a network buffer, which is also
     back pressure from downstream.
   - `WAITING` or `TIMED_WAITING` in a client library: the task waits for an external
     system.
4. Press `r` after a few seconds to take a second dump. Frames that do not change between
   the two dumps show where the thread is stuck.

## The Log tab is empty or says a file is missing

Flink serves log files only when it writes logs to files. Many container setups log only
to the console, and then the Log List is empty and the Log tab answers with HTTP 404
or 500. flinktop says so instead of showing an error. Read those logs where the console
goes:

```bash
docker logs <container>
kubectl logs <pod>
```

To see logs in flinktop as well, configure Flink's log4j to also write to a file in the
log directory.

## What flinktop does not show yet

flinktop covers the read-only views of the Web Dashboard except two: the timeline of a whole
job, for which each vertex has its own, and the result files of the profiler, which are HTML
pages. Of the actions that change a cluster, it can only
[trigger a checkpoint, take a savepoint, rescale, stop or cancel a job](README.md#actions). The [roadmap](ROADMAP.md) says what comes next.
