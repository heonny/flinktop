# Security

## Supported versions

Fixes go into the latest release only.

## Reporting a vulnerability

Please do not open a public issue. Report it privately through
[GitHub's form](https://github.com/heonny/flinktop/security/advisories/new), which only the
maintainer can read. Include the flinktop version, what an attacker could do, and the steps
to reproduce it.

## What flinktop does and does not protect

- It sends only HTTP GET requests, to the address given with `--url`. It writes no files.
- It supports neither HTTPS nor authentication, so whatever it reads, such as logs, crosses
  the network in clear text. Prefer running it on a cluster node, or through an SSH tunnel.
- Flink hides the values of options whose names look like secrets, but not of the same names
  inside JVM options, such as `-Dmy.password=...` in the Env and Config tabs.
- Logs, stack traces and job names may contain sensitive data. Check screenshots and pasted
  output before you share them.
