# Space Sync

Space Sync (`ssync`) is an experimental UDP file-transfer tool for asymmetric
and intermittent links, such as one spacecraft and one ground station. It can
send with no return path at all, repair losses when a slow return path exists,
and resume after an outage or a restart.

It is meant for protocol experiments and testing. It is not flight-qualified,
and it has no built-in authentication or encryption: run it only on a private,
access-controlled network. See [the security policy](https://github.com/dcajacob/ssync/blob/master/SECURITY.md).

New here? Start with [Getting started](getting-started.md), then read about
[the node](nodes.md) and [moving files with `ssync`](client.md).

```{toctree}
:caption: Using ssync
:maxdepth: 1

getting-started
installation
nodes
client
outcomes
recovery
configuration
deployment
```

```{toctree}
:caption: Testing a link
:maxdepth: 1

local-lab
tcpdump-debugging
wireshark
development
```

```{toctree}
:caption: How it works
:maxdepth: 1

draft-space-sync-transport-00
streaming-repairs
```

```{toctree}
:caption: Project history
:maxdepth: 1

space-sync-design
architecture-evaluation-roadmap
announcement-readiness-2026-09-28
announcement-implementation
release-checklist
```

The pages under *Project history* are kept as a record. They describe earlier
designs and reviews, not the current behaviour.
