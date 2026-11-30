# Contributing

Space Sync is an experimental Linux/Python transport. Small, testable changes
and reproducible interoperability or impairment reports are welcome.

Use Python 3.11–3.15 (3.13 default) and `uv sync --locked --dev`. The `space`
core (`ssyncd` and the `ssync` client) targets Python 3.9–3.15 with zero
third-party runtime dependencies; the monitor and local lab require Python
3.11+. Before submitting a change:

```bash
uv run --locked ruff check .
uv run --locked mypy
uv run --locked pytest -q
make wheel
```

Tests need localhost UDP sockets. A sandbox refusal to create/bind a socket is
not evidence of a transport failure. Run networking tests in an isolated local
environment that permits loopback; never target other people's receivers.

For protocol changes, update the specification and independent wire vectors.
For filesystem, recovery, and outcome changes, add tests asserting the safety
invariant, including failure/restart paths. Test an extracted source archive and
an installed wheel when changing packaging. Preserve the dependency-free space
profile and optional monitor loading.

Bug reports should include version/commit, OS/Python, exact configuration,
feedback mode, packet size/rate, expected vs actual outcomes, relevant logs, and
whether receiver hashes match. Redact payload data and sensitive network details.
Use [GitHub issues](https://github.com/dcajacob/ssync/issues) for ordinary reports.
See [SECURITY.md](SECURITY.md) for sensitive findings.
