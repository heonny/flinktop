# Security

## Supported versions

Fixes go into the latest release only.

## Reporting a vulnerability

Please do not open a public issue. Report it privately through
[GitHub's form](https://github.com/heonny/flinktop/security/advisories/new), which only the
maintainer can read. Include the flinktop version, what an attacker could do, and the steps
to reproduce it.

## What flinktop does and does not protect

- Without `--allow-actions` it sends only HTTP GET requests. It connects only to the address
  given with `--url`, or where that redirects, and writes no files. It reads through a proxy set
  in the environment, as with `HTTPS_PROXY`; requests that change the cluster use neither proxy
  nor redirect.
- With `--allow-actions` it can also send requests that change the cluster, each after a
  typed confirmation. That protects against mistakes, not against people: whoever reaches
  the REST API can send the same requests without flinktop. Restrict who reaches it, for
  example with `security.ssl.rest.authentication-enabled`. Flink's `web.cancel.enable:
  false` is no protection either; Flink 1.20, 2.0 and 2.3 still cancel a job on request.
- Do not combine `--allow-actions` with `--insecure` on a network you do not trust. Someone
  in between could show you another job than the one the request reaches.
- Over `http://`, whatever it reads, such as logs, crosses the network in clear text. Use
  HTTPS, run it on a cluster node, or go through an SSH tunnel.
- Over `https://`, it trusts the public certificate authorities, or only those in
  `--ca-cert`. `--insecure` turns that check off, and the header line then says so.
  It never follows a redirect from HTTPS to HTTP.
- Flink hides the values of options whose names look like secrets, but not of the same names
  inside JVM options, such as `-Dmy.password=...` in the Env and Config tabs.
- Logs, stack traces and job names may contain sensitive data. Check screenshots and pasted
  output before you share them.
