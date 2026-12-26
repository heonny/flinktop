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
- Over `http://`, whatever it reads, such as logs, crosses the network in clear text. Use
  HTTPS, run it on a cluster node, or go through an SSH tunnel.
- Over `https://`, it trusts the public certificate authorities, or only those in
  `--ca-cert`. `--insecure` turns that check off, and the header line then says so.
  It never follows a redirect from HTTPS to HTTP.
- Flink hides the values of options whose names look like secrets, but not of the same names
  inside JVM options, such as `-Dmy.password=...` in the Env and Config tabs.
- Logs, stack traces and job names may contain sensitive data. Check screenshots and pasted
  output before you share them.
