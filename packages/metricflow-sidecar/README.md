# metricflow-sql-sidecar

metricflow-sql's `metricflow-serve`, the server that compiles MetricFlow semantic SQL (see
`metricflow_sql.server.serve`), as an executable that needs no Python environment. It embeds a
standalone CPython 3.12 and metricflow-sql's `server` extra, as a
[pex scie](https://docs.pex-tool.org/scie.html), so it runs wherever its platform does, e.g. in
a dbt environment on Python 3.9, or for a tool with no Python at all.

```python
from metricflow_sql_sidecar import server_path

server_path()  # e.g. .../site-packages/metricflow_sql_sidecar/bin/metricflow-serve
```

Its first run unpacks it into the user's cache, `~/Library/Caches/nce` and `pex` on macOS and
`~/.cache` on Linux, which takes a few seconds; later runs start at once.

The executable is a scie, whose launcher finds its own file through `/proc/self/exe` on Linux, so
it can't start where `/proc` isn't mounted, as in some sandboxed environments. On Linux,
`server_command` runs the same CPython and PEX without the launcher, unpacked into the user's cache
on first use and checked against the scie's manifest, in an environment without the variables that
configure Python or a PEX. Elsewhere it runs the executable itself:

```python
from metricflow_sql_sidecar import server_command

command = server_command()
subprocess.run([*command.argv, "--help"], env=command.env)
```

## Building

Each wheel is built for the platform it's built on, from the workspace's metricflow-sql and the
dependencies its `uv.lock` pins, so CI builds one per platform: macOS (arm64, x86_64), Linux
glibc (x86_64, aarch64) and Windows (x64). It's built with uv, and only as a wheel:

```sh
uv build --wheel packages/metricflow-sidecar
```
