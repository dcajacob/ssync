# Development and troubleshooting

## Run the checks

```bash
uv sync --locked --dev
uv run --locked ruff check .
uv run --locked mypy
uv run --locked pytest -q
uv run --locked python scripts/run_loopback_tests.py
```

Tests need localhost UDP sockets. The lab tests also need unprivileged network
namespaces; see [the lab's namespace permission](local-lab.md#ubuntus-one-time-namespace-permission).
See the [contributing guide](https://github.com/dcajacob/ssync/blob/master/CONTRIBUTING.md)
for what a change should include.

## Build this site

```bash
uv run --no-project --with-requirements docs/requirements.txt sphinx-build -W -b html docs docs/_build/html
```

Read the Docs builds it the same way from `.readthedocs.yaml`.

## Inspect the effective settings

```bash
ssync --version
ssync config            # the node's settings after the config files are applied
ssync -c status         # the running node, its link and its transfers
```

Configuration loads from `~/.config/ssync/config.toml`, then `~/.ssync.toml`,
then `./.ssync.toml`; command-line arguments take precedence. The checked-in
[`ssync.example.toml`](https://github.com/dcajacob/ssync/blob/master/ssync.example.toml)
is opt-in and does not tune a checkout by itself. See the
[configuration reference](configuration.md).

## Troubleshooting a transfer

Check these before changing repair timing:

1. Bind errors on the receiver.
2. The effective configuration on both ends (`ssync config ...`).
3. File permissions on the receiver root.
4. Packet size against the path MTU, and the sender rate against the link.
5. Both UDP directions, with a [packet capture](tcpdump-debugging.md).

## Publishing results

The [local lab](local-lab.md) and [packet capture](tcpdump-debugging.md)
support disposable Linux test setups.
They are not evidence of flight performance. For published results, record the
revision, the link conditions, receiver hashes, repeated trials and resource
measurements.
