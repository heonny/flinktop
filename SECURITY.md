# Security

## Supported versions

Fixes go into the latest release only.

## Reporting a vulnerability

Please do not describe the vulnerability in a public issue. Open an
[issue](https://github.com/heonny/flinktop/issues/new) that only says you have a security
report, and the maintainer will arrange a private way to send the details.

## What flinktop does and does not protect

- It sends only HTTP GET requests, to the address given with `--url`. It writes no files.
- It supports neither HTTPS nor authentication, so whatever it reads, such as logs, crosses
  the network in clear text. Prefer running it on a cluster node, or through an SSH tunnel.
- Logs, stack traces and job names may contain sensitive data. Check screenshots and pasted
  output before you share them.
