# Security policy

This project is experimental and has no production security support commitment.
The supported review target is the latest announced experimental release, or
current development code before the first release.

Do not expose ssync directly to untrusted networks. It has no built-in peer
identity, authentication, confidentiality, or anti-replay protocol — it is
intentionally designed to be wrapped by link-layer security (such as CCSDS
SDLS or a link encryptor), IPsec (or another authenticated network-layer
tunnel), or both, rather than duplicating cryptography inside the transfer
framing. Operate it inside an access-controlled network or authenticated
encapsulation, as an unprivileged user, with a private receiver directory.
Untrusted local users must not be able to alter or rename receiver directories
or internal state. Hashes verify content consistency, not sender identity.

A node acts on requests from its configured peer's address with no further
check. Anything able to send datagrams from that address can list and fetch the
files in the node's outbox, upload into its inbox, and, unless the node runs
with `allow_delete = false` (`--no-allow-delete`), delete outbox files.
`allow_browse = false` refuses listing and fetching altogether. Turn these off
wherever the link itself is not trusted.

`allow_anywhere` (`--allow-anywhere`) is off by default and goes much further:
the peer can then read any file the node's user can read, write or replace any
file that user can write, and delete with `allow_delete`. Enable it only on a
link you would trust with a shell as that user, and run the node as an
unprivileged user.

## Reporting a vulnerability

Use GitHub's **Security → Report a vulnerability** on this repository when that
private reporting option is enabled. If it is unavailable, open an issue asking
for a private contact channel **without exploit details, affected private data,
or reproduction payloads**. The maintainer should arrange a private channel
before receiving sensitive material. Do not assume a public issue is private.

Include the affected revision, impact, prerequisites, and a minimal isolated
reproduction. Do not test against third-party or operational receivers.

The release checklist requires verifying a working private reporting route
before public announcement. This file does not imply that GitHub account-level
settings have already been changed.
