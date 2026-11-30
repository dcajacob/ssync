# Installation

The supported runtime is Linux with **Python 3.9–3.15** for nodes and the CLI
(`space` profile, zero third-party runtime dependencies), and **Python 3.11–3.15**
for the terminal monitor and local link lab (`ground` profile).

## Space or ground profile

```bash
python3 -m pip install '.[space]'   # no third-party runtime dependencies
python3 -m pip install '.[ground]'  # adds Textual for the monitor
```

Both profiles include `ssyncd` (the node) and `ssync` (its client). A plain
install is minimal, like `space`. Running the monitor without Textual reports how
to install the ground extra.

The project does not yet have a public package-index release. Use a reviewed
checkout or the exact artifact from an announced release; do not infer ownership
of a package-index name.

## Build a wheel

Build with Make and uv:

```bash
make wheel
make wheel DIST_DIR=artifacts/dist BUILD_FLAGS=--offline
```

The offline build needs cached build dependencies. The wheel and source archive
are placed in the chosen directory; the wheel is built through the source
archive. To install a local wheel without an index:

```bash
python3 -m pip install --no-index './dist/ssync-0.1.0-py3-none-any.whl[space]'
```

Ground installs also need Textual and its dependencies, from an index or a
prepared local wheelhouse. Make and uv are not needed on the target host.

To run ssync as a service, see [Experimental deployment](deployment.md).
