# Contributing to flinktop

Bug reports, ideas and pull requests are welcome, in English or Korean.

## Reporting a bug

Open an [issue](https://github.com/heonny/flinktop/issues) with the flinktop version from
`flinktop --version`, the Flink version, what you did, what you expected and what you saw.
For wrong numbers or wrong advice, the matching REST response helps most, for example:

```bash
curl http://localhost:8081/jobs/<job-id>
```

Remove host names, credentials and business data first. Report security problems as
[SECURITY.md](SECURITY.md) describes.

## Before a larger change

Open an issue first. The [roadmap](ROADMAP.md) shows what is planned. Two limits are
deliberate: flinktop only reads from the cluster unless started with `--allow-actions`, and
it stays a single binary that runs on an air-gapped server.

## Build and test

You need Rust 1.88 or later and a C compiler, which the TLS library is built with.

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

CI runs the same commands on every pull request, with the tests on Linux, macOS and Windows,
and a build with Rust 1.88. On main it measures the lines that `cargo test` runs, for the
coverage badge in README. It also opens every screen against Flink 1.20 to 2.3. With Docker
and tmux you can do the same:

```bash
tools/start-flink.sh flink:2.3
tools/smoke.sh target/debug/flinktop http://localhost:8081
```

A new screen belongs in `tools/smoke.sh`. `tools/smoke-tls.sh` checks what must be refused over
HTTPS.

`tools/smoke-actions.sh <flinktop binary> flink:2.3` checks what changes a cluster. It starts
a cluster of its own and takes no address, so that it cannot act on a real one. It needs a
host that reaches containers by address, as Linux does.

`tools/measure-analysis.py <flinktop binary> flink:2.3` causes every kind of problem that Analysis
names and measures how long that takes. Run it after a change to the diagnosis. It starts
clusters of its own too, and needs the same kind of host.

`tools/measure-large.py <flinktop binary> flink:2.3` measures time, memory and the load on the
JobManager with 100 TaskManagers, 100 jobs and a vertex of 1,000 subtasks. Run it with a release
build after a change to what flinktop asks Flink for. It needs Linux and about 6 GB for docker.

`tools/screenshots.py <flinktop binary for Linux> <Chrome>` takes the pictures of README and GUIDE
again, with the made-up jobs of `tools/Demo.java`. Run it after a change to a screen they show, and look at
each picture before you commit it.

To try a change against a real cluster, start one with Docker:

```bash
tools/start-flink.sh flink:2.3
cargo run
docker rm -f flinktop-jobmanager flinktop-taskmanager
```

## Where things are

| Path | Contents |
|---|---|
| `src/main.rs` | Arguments, app state, key handling and the refresh thread |
| `src/api.rs`, `src/api/` | REST client and response types |
| `src/actions.rs`, `src/actions/` | Requests that change the cluster, and the confirmation before them |
| `src/diagnosis.rs`, `src/diagnosis/` | Rules that turn measurements into findings |
| `src/tls.rs` | Certificates for HTTPS |
| `tools/` | A local Flink cluster, and a check of every screen against it |
| `src/history.rs` | Past values behind the sparklines |
| `src/scan.rs` | Background diagnosis of all jobs and nodes for the Jobs and Analysis views |
| `src/analysis.rs` | The problems of all jobs and nodes in one list |
| `src/investigation.rs`, `src/investigation/` | The search for the cause of one problem in logs and threads |
| `src/node.rs`, `src/node/`, `src/viewer.rs` | Logs, thread dumps, configuration and metrics of a node |
| `src/ui.rs`, `src/ui/` | Drawing; `src/ui/advice/` puts findings into words |

## Guidelines

- **Missing data is not good news.** When Flink does not report a value, show that it is
  unknown.
- **Count the requests.** Every request goes to the JobManager of a cluster that may already
  be in trouble. Load only what the open view needs.
- **Test rules without a cluster.** A new diagnosis rule needs a test for when it applies and
  one for when it must stay silent.
- **Keep the languages together.** Advice exists in English and Korean in the code, and in
  `GUIDE.md` and `GUIDE.ko.md`. Change all of them in one pull request, and likewise
  `README.md` and `README.ko.md`. If you do not write Korean, say so in the pull request.
- **Check option names.** Verify a Flink option against the documentation of Flink 1.20 and
  2.x before suggesting it.
- **Record user-visible changes** in `CHANGELOG.md`.

Commit messages start with a type, such as `feat: add ...`, `fix:`, `docs:`, `refactor:`,
`test:`, `ci:` or `chore:`, and the body says why.

## Releasing

For maintainers: set the version in `Cargo.toml`, run `cargo build` so that `Cargo.lock`
follows, date the section in `CHANGELOG.md`, commit, and push a tag such as `v0.3.0`. The
release workflow checks that the tag matches the version, then builds and publishes the
binaries. Once they are published, set every `url` and `sha256` in `Formula/flinktop.rb` of
[homebrew-tap](https://github.com/heonny/homebrew-tap) to the new release, from its
`SHA256SUMS`. Nothing does that by itself, and `brew install` stays at the old version until
then.

By contributing, you agree that your work is licensed under the
[Apache License, Version 2.0](LICENSE).
