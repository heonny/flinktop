# flinktop

[한국어](README.ko.md)

[![Release](https://img.shields.io/github/v/release/heonny/flinktop)](https://github.com/heonny/flinktop/releases/latest)
[![CI](https://github.com/heonny/flinktop/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/heonny/flinktop/actions/workflows/ci.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/heonny/flinktop/badges/coverage.json)](https://github.com/heonny/flinktop/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/heonny/flinktop)](LICENSE)

A terminal UI for Apache Flink clusters that shows what the Web Dashboard shows, and says
what to look at first and which setting to consider.

![Jobs view: the DIAG column marks a bottleneck and a job in a restart loop](docs/img/jobs.png)

![Analysis view: the problems of all jobs, with what to do first for the selected one](docs/img/analysis.png)

It is built for on-site maintenance where the JobManager's web port cannot be reached from
your laptop: SSH into a cluster node and run `flinktop` there. It is a single binary that
reads the same REST API as the Web Dashboard. It only reads and never changes the cluster,
unless you start it with [`--allow-actions`](#actions). It connects to nothing but the
address you give it, or where that redirects, through a proxy if the environment sets one.

- **Jobs:** vertices with busy time, back pressure and throughput, per-subtask details,
  checkpoints and exceptions
- **Cluster:** CPU, heap, managed memory and heartbeat of every node, with logs, stdout and
  thread dumps
- **Analysis:** what is wrong in all jobs and nodes, the worst first, in plain words: what it
  means for the job and what to do first. It starts with flinktop.
- **Diagnosis:** bottlenecks, failing checkpoints, kinds of `OutOfMemoryError`, restart
  loops and lost TaskManagers, each with evidence, steps, and the current value of the
  settings it suggests

When a job is slow, fails, or runs short of memory, the [troubleshooting guide](GUIDE.md)
goes from the symptom to the cause.

## Requirements

- Flink 1.20 or later. CI opens every screen against 1.20, 2.0, 2.1, 2.2 and 2.3.
- Flink on Kubernetes has been tried on a test cluster with Flink 2.3 only, not in production.
- Access to the JobManager's REST endpoint, over HTTP or [HTTPS](#https). User names and
  passwords, as a proxy in front of Flink may ask for, are not supported.

## Install

With Homebrew on Linux or on a Mac with Apple silicon:

```bash
brew install heonny/tap/flinktop
```

Or download the archive for your platform from the
[latest release](https://github.com/heonny/flinktop/releases/latest):

| Platform | Archive ends in |
|---|---|
| Linux x86_64 | `x86_64-unknown-linux-musl.tar.gz` |
| Linux arm64 | `aarch64-unknown-linux-musl.tar.gz` |
| macOS on Apple silicon | `aarch64-apple-darwin.tar.gz` |
| Windows x86_64 | `x86_64-pc-windows-msvc.zip` |

The Linux binaries are static and need nothing installed, so on an air-gapped server it is
enough to copy the archive over with `scp`. Each release has a `SHA256SUMS` file. To check
and unpack an archive on Linux:

```bash
sha256sum --check --ignore-missing SHA256SUMS
tar -xzf flinktop-*-x86_64-unknown-linux-musl.tar.gz
```

The archive unpacks into a directory of its own name, which holds `flinktop`, this README and
the troubleshooting guide. Run `flinktop` from there, or copy it to a directory on your `PATH`.

With Rust 1.88 or later and a C compiler, you can build it instead. A Mac with an Intel
processor has no archive and no Homebrew formula, so this is the way there:

```bash
cargo install --locked --git https://github.com/heonny/flinktop
```

To upgrade, run `brew upgrade flinktop`, download the archive of the new release, or run the
`cargo install` line again. `flinktop --version` says which version runs, and the
[changelog](CHANGELOG.md) what changed: before 1.0, a release may change keys and options.

## Usage

```bash
flinktop                                  # http://localhost:8081, refresh every 2s
flinktop --url http://jobmanager:8081 --interval 5
flinktop --lang ko                        # the diagnosis in Korean
```

`-u` and `-i` are short for `--url` and `--interval`. `flinktop --help` lists all options.

flinktop reads through the proxy that `ALL_PROXY`, `HTTPS_PROXY` or `HTTP_PROXY` names, also from
`localhost`, except for the hosts in `NO_PROXY`.

### HTTPS

For a cluster with `security.ssl.rest.enabled`, pass the certificate that signed the
cluster's own, in PEM format. A cluster that also authenticates its clients needs a
certificate and key from you:

```bash
flinktop --url https://jobmanager:8081 --ca-cert ca.pem
flinktop --url https://jobmanager:8081 --ca-cert ca.pem --client-cert me.pem --client-key me.key
```

`--insecure` accepts any certificate. Use it only where nobody can get between you and the
cluster.

### Actions

flinktop can trigger a checkpoint, take a savepoint, change the parallelism of a running job,
stop a job with a savepoint, and cancel a job without one. This is off unless you ask for it,
together with the address:

```bash
flinktop --url http://jobmanager:8081 --allow-actions
```

The header line then says `ACTIONS ON`. Open a job, press `x` and choose with `j` and `k`.
flinktop shows the cluster, the job and what can happen, and sends the request once you have
typed what it asks for: `yes`, or to rescale, stop or cancel a job the first six characters of
its id. Where those are all zeros, as they can be in application mode, it asks for the job's name.

![The actions of a job, chosen with x](docs/img/actions.png)

- It does not take a pasted answer. Keys that arrive all at once are dropped, and it asks you to
  type.
- It never repeats a request by itself. If the answer gets lost, it says `unknown` and keeps asking
  Flink for the outcome, by an id chosen before sending. Until that is known, `x` offers to
  send the same request again under the same id. A cancel or rescale has no id: flinktop watches
  the job instead, and `x` offers every action again.
- Until an action is over, the job takes no other from flinktop, except a cancel. A rescale
  that is not done after about 100 seconds, or whose outcome is unknown, holds up nothing.
- When you quit, it prints what it sent, with the job, the id and the outcome. Quitting does
  not stop an action.
- It takes no proxy from the environment for these requests.

A checkpoint costs the job I/O, and if it fails, a job that tolerates no failed checkpoint
restarts. The question says so for such a job.

A savepoint goes to the directory the cluster is configured with, by
`execution.checkpointing.savepoint-dir` or the older `state.savepoints.dir`, in the canonical
format. Without either, flinktop refuses to take one. Flink keeps a savepoint until you delete
it, unless a job is restored from it in `CLAIM` mode. If one fails, the job may restart or fail: Flink 2.0 and 2.1 restart a job whose state
they cannot write in that format, such as Flink's own example `StateMachineExample`.

Changing the parallelism needs the Adaptive Scheduler. Type the new parallelism of each vertex
you want to change; the others stay as they are. The job starts again from its latest checkpoint,
so output that is not exactly-once may appear twice. flinktop refuses it for a job without
checkpoints, which would lose its state. The number is the most Flink may use: with too few
slots it settles for fewer. Flink may also wait for the next checkpoint. It counts as succeeded
once the job runs with what you typed. If that takes longer than about 100 seconds, flinktop
says how far it is, and you can ask for another parallelism.

Stopping takes such a savepoint and ends the job, which nothing starts again by itself. It counts
as succeeded once the savepoint is there and the job has finished. A cluster in application
mode shuts down with its job, so flinktop may see only the savepoint. It then shows where that is
and says that it did not see the job finish. With `web.cancel.enable: false`, flinktop refuses
to stop or cancel a job.

Canceling ends the job at once, without a savepoint. Unless the job is set to
`RETAIN_ON_CANCELLATION`, Flink deletes its checkpoints then, and its state is lost. The question
says whether that is so, and how old the latest checkpoint was when it was read. If a savepoint may still be being
taken, canceling loses it, so flinktop asks a second time and wants `lose it` typed. It counts as
succeeded once the job is `CANCELED`. If the cluster shuts down with the job before that is seen,
it stays `unknown`.

### Keys

| Key | Action |
|---|---|
| `j` / `↓`, `k` / `↑` | Move selection, or scroll a text by a line |
| `Enter` / `l` / `→` | Open the selected job, problem, checkpoint, node or log file. On the cards of a job's graph, `Enter` opens the selected vertex in the Vertices section |
| `a` | In the Analysis view, look for the cause of the selected problem |
| `Tab` | Switch between the Jobs, Cluster and Analysis views, a job's sections, or a node's tabs |
| `Shift+Tab` | Go to the previous view, or the previous section of a job |
| `1` to `7` | Jump to a job's section or a node's tab by number |
| `[` / `]` | Switch the tab of the panel under the vertex table, or the page of the Checkpoints and Job sections |
| `PageUp` / `PageDown` | Scroll the panel under a table, the Diagnosis section, or a page of text; in a node's text, `Space` goes down a page too |
| `g` / `Home`, `G` / `End` | Jump to the top or the end of a node's text |
| `g` | In a job: open its graph, on the vertex that is selected |
| `h` `j` `k` `l` / arrows | On the cards of a job's graph: move to the card above or below, or along the lines to the vertex before or after |
| `/`, `n` / `N` | Search a node's text, ignoring the case of ASCII letters, then go to the next or previous match |
| `/`, `m` | In the vertex panel: filter the Metrics tab by words of a name; `m` goes through the usual, the custom and all metrics there, or changes the mode of the FlameGraph tab. On a job's graph, `m` switches between the cards and a list |
| `x` | In a job, with `--allow-actions`: open the actions |
| `f` | Follow a log: reload it every refresh interval and stay at its end. On the cards of a job's graph: stop or start the flow on the lines |
| `Esc` / `h` / `←` / `Backspace` | Back one level. `Esc` first ends a search or an investigation, goes back to the usual metrics in the Metrics tab, and quits from the job list. On the cards of a job's graph, `h` and `←` move instead |
| `r` | Refresh now, including data that is otherwise reused for some seconds; in a node view, reload the open tab |
| `M` | Leave the mouse to the terminal, or take it again |
| `q` | Quit; asks for a second press while an action is not over |
| `Ctrl-C` | Quit at once, from anywhere |

While you type a filter, a search or an answer to the actions dialog, letters are text, and `Esc`
ends the typing or closes the dialog.

### Mouse

| Mouse | Action |
|---|---|
| Click a tab | Go to that view, section of a job, tab of a node, or tab or page of a panel. In the Metrics tab, the choices under the panel and its filter work the same way |
| Click a row, a card of a job's graph or a dot on its map | Select it. A click on what is selected opens it, as `Enter` does |
| Wheel | Over a table or the cards of a graph: move the selection. Over a panel or a text: scroll it by three lines |

The actions and their questions take keys only, so that a slip of the hand changes nothing on a
cluster. While flinktop runs, the terminal gives it the mouse. `M` hands it back to the terminal,
to select text and scroll as usual, and `M` again takes it. For a single selection you can also
hold `Shift` while you drag, or `Option` in the macOS Terminal and iTerm2.

Times are relative, such as `3m 04s ago`. Where there is room, the date and time follow in
the cluster's time zone, as in Flink's logs; Flink tells only the current offset, so times from
before a change to or from daylight saving are an hour off. Cells that do not fit end in `…`. In a job, the panel under each table shows the selected
row in detail: for a vertex, its operator tree and the same fields as the Web Dashboard's
vertex Detail tab; for a checkpoint, its failure message and path, wrapped; for an
exception, its stack trace and the tasks that failed with it.

The vertex panel has more tabs, switched with `[` and `]`: the vertex's subtasks, their
earlier attempts, the subtasks grouped by TaskManager, back pressure and watermark per subtask, user
accumulators, and a timeline of the states each subtask went through. The last two are:

- **Metrics:** the usual metrics with a chart of how they moved since the tab was opened, and the
  range it covers. `m` goes on to the custom ones, which your job registers itself, and then to
  all that the vertex has. `/` narrows them, or what an earlier filter left, down while you
  type: `kafka lag` keeps the names that have both words. Enter keeps the filter. Esc
  while you type undoes it, and Esc after that goes back to the usual metrics. The charts start over when the choice of metrics changes.
- **FlameGraph:** where the task threads spend their time, as text, with your own code in
  bold. `m` switches between all, on-CPU and off-CPU samples. The cluster needs
  `rest.flamegraph.enabled: true`, and it samples the threads only while someone looks.

![A running job's vertices, with the back pressure of the selected one's subtasks in the panel](docs/img/job-running.png)

![The Metrics tab after m: four metrics that the job registers itself, and how they moved](docs/img/metrics.png)

`Enter` on a checkpoint opens it: which operators acknowledged it, how long each took and
how much it stored, and for the selected operator the start delay, alignment, sync and async
time of every subtask. `[` and `]` switch the checkpoint list to the job's checkpoint
configuration, with each value under the option that sets it.

![A failed checkpoint: the operators that never acknowledged it are red](docs/img/checkpoint.png)

The Job section, on `5`, shows the job's execution configuration and user parameters, and
with `[` and `]` its user accumulators, the job graph,
and Data Skew: how unevenly each vertex's subtasks receive records. Flink itself hides the values of parameters whose
names look like secrets, such as `db.password`. A job opens on its graph, which is the third of
these pages, so `5` stays there: press `[` twice for the configuration.

A job opens on its graph, and `g` goes back to it from anywhere in the job. It draws a card for each vertex, with its state,
parallelism, BUSY and BP, in one column for each stage of the flow. The lines between the cards
name how the records are distributed, such as `HASH`, `FWD` or `REBAL`, which the
[guide](GUIDE.md#the-names-on-the-lines-of-the-graph) explains. Where lines from several
vertices join before a card and differ in that, each is named with its vertex, as in
`#1 BCAST, #3 HASH`. A line that passes a stage runs between the cards of it. The frame of a card is red
or yellow for the cause of a bottleneck, yellow for a vertex that waits for it, and in the color of
its state when the vertex is not running. Move between the cards with the arrows or `h` `j` `k`
`l`; the panel under them shows the selected vertex in detail, and `Enter` opens it in the Vertices
section with all its tabs. A graph larger than the screen follows the selected card and shows whole
stages only; `»` and `«` mark a line that goes on in a stage off screen. While records leave a vertex, a
bold piece moves along its lines to the vertices that read it: green, or yellow and red as the
back pressure of the vertex or the busy time of the one it leads into, as the vertex table colors
them. `f` stops it, which saves a slow connection a few
cells every 0.2 seconds. On a terminal
of 100 columns or more, a map next to the panel shows the whole graph as dots, green where a card
has a plain frame and else in the color of the frame, with a frame around the stages and rows on
screen. `m` switches to a list of the vertices with the lines to their left, which also takes the
place of the cards where they do not fit.

![The graph of a job: a source feeds a busy vertex and, past it, one of the two sinks](docs/img/graph.png)

The Cluster view lists the JobManager, then each TaskManager with its slots, CPU load,
heap and managed memory use, and last heartbeat; for a TaskManager, the panel shows its
address, hardware and memory layout. `Enter` opens a node's log, stdout, log files and
thread dump. A log larger than 16 MB shows its last 16 MB. When Flink logs to the console,
as it usually does in containers, there are no log files to show; read them with
`docker logs` or `kubectl logs`.

![Cluster view with the JobManager and two TaskManagers](docs/img/cluster.png)

![The JobManager's log in the node view, searched for a failure](docs/img/node-log.png)

A node view also has a Metrics tab, reloaded every refresh interval: heap, metaspace,
managed, direct and network memory, garbage collection, CPU, threads and open files, with
sparklines for the most telling ones. The JobManager's has two more: Config, the options it
was started with, and Env, its JVM version, options, classpath and the uploaded jars. `/` searches them like a log.

## Diagnosis

The advice comes from fixed rules applied to the numbers flinktop reads, so the same
numbers always give the same answer.

![The Diagnosis section: a bottleneck and the checkpoints failing behind it](docs/img/diagnosis.png)

**The Analysis view** lists the problems of all jobs and nodes, the most severe first. For the
selected one it says what it means for the job, what to do first, the evidence, and what the
problem is called in Flink. `Enter` opens the job's Diagnosis section, or the node in the Cluster
view, with every step and setting, and `Esc` leads back.

flinktop starts to look when it starts. A start screen shows how far the first checks are, for
3 seconds at the most, and any key skips it. The view's name then carries the number of problems,
and `…` until everything has been checked: a bottleneck has to last 20 seconds, a late heartbeat 30
and a full heap 60. `?` means that nothing was found, but not everything could be read. Of the time
before it started, flinktop knows what Flink still remembers: failures, failed checkpoints and
failed jobs, but not a TaskManager that is gone.

`a` in the Analysis view looks for the cause of the selected problem where that takes longer. The
status line offers it when there is something to look at:

| Problem | What flinktop reads |
|---|---|
| The job fails, or a TaskManager is lost or silent | The logs of the JobManager and of that TaskManager, of the 2 minutes before, and while it is silent |
| Checkpoints fail | The JobManager's log, which has the reason that Flink's own pages leave out |
| A vertex cannot keep up | What the thread of its busiest subtask is doing, in 5 looks over a second or two |

![A finished search: the vertex waits in the job's own code, with the line](docs/img/investigation.png)

It shows each step, with a bar where the size is known. `Esc` stops it, what was found is kept
for a minute, and `a` looks again. A whole log is read each time, as Flink serves no parts of
it. Of a log larger than 16 MB only the end is searched. Flink can show neither the log of a
TaskManager that is gone nor one that is only written to the console, and flinktop finds the
time only in the log format that Flink ships with. The log of the JobManager is about all jobs,
so only lines that name the job or the TaskManager count as a likely cause. When a TaskManager
was lost is taken from the clock of the machine that flinktop runs on.

**In a job**, the line under its name states the most severe problem. The Vertices section
marks a bottleneck with `●`, and the Diagnosis section, on `4`, lists every finding. It
covers bottlenecks, back pressure, checkpoints and failures of the last hour, and explains
why a failed job failed. A bottleneck is reported once it has lasted 20 seconds.

**In the Cluster view**, it reports a heap that stays full for a minute, a full metaspace,
heartbeats that stop, and TaskManagers that disappear while flinktop runs.

**Current values** stand in brackets next to each suggested setting:

| Shown | Meaning |
|---|---|
| `now …` | In effect for the job or the TaskManagers, as Flink reports it; a range when TaskManagers differ |
| `cluster config …` | What the JobManager was started with. A job or a TaskManager's own configuration can override it. |
| `not in cluster config` | Not set there, so Flink's default applies unless the job sets it |
| `current value unknown` | Flink did not answer |

**In the Jobs view**, the DIAG column sums this up for every job, and the line above the
table explains the selected one:

| DIAG | Meaning |
|---|---|
| `●2` | Two findings; red when one is critical, else yellow |
| `○` | A possible problem, still being confirmed |
| `ok` | Nothing found |
| `?` | Something could not be judged, such as a source for which Flink reports no busy time |
| `…` | Not checked yet |
| `-` | Finished or canceled |

flinktop checks each job at most every 10 seconds, only while the Jobs, Cluster or Analysis view
is open, and spends at most about a quarter of the time on it, apart from the first 3 seconds. One
check takes a request per vertex and four more. It reads the nodes as often, in every view, with a
request per TaskManager and two more. On a slow connection with many jobs, the column fills in over several refreshes.

## What stays stable

flinktop follows [Semantic Versioning](https://semver.org/). From 1.0.0 on, only a major release
removes or changes one of these:

- **Options:** their names, defaults and meaning.
- **Keys:** what each key under [Keys](#keys) does.
- **What it may do to a cluster:** without `--allow-actions` it only reads, and with it, it sends
  nothing you have not confirmed.
- **Exit codes:** `0` after you quit, also when Flink could not be reached; `1` when flinktop could
  not start or an error ended it; `2` for a wrong option. Any other means a crash or a signal.
- **Flink versions:** every version it supports, from 1.20 on. A new Flink version is added in a
  minor release.

A minor release may add options and keys. The text and layout of the screens, what is printed when
you quit, and the thresholds and advice of the diagnosis can change in any release, so do not have
a script read them. Until 1.0.0, a minor release may change anything here, and the
[changelog](CHANGELOG.md) says so.

## Contributing

Bug reports, ideas and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains
how to build, test and try a change against a local Flink cluster. Please report security
problems as [SECURITY.md](SECURITY.md) describes. Changes per release are in the
[changelog](CHANGELOG.md), and plans in the [roadmap](ROADMAP.md).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

---

Apache Flink, Flink, and Apache are trademarks of The Apache Software Foundation.
This project is not affiliated with or endorsed by The Apache Software Foundation.
