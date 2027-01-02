# idle-aware-supervisor

A Python 3.10+ process supervisor, CLI, and read-only stdio MCP server for workers
that spend long stretches waiting for queues or model responses. It uses the
standard library at runtime. A separate token calculator helps workers reserve
room for an answer before they request reasoning tokens.

## Why log-age supervision breaks AI agents

A queue consumer might go ten minutes without receiving a job. A summarizer
might spend two minutes inside a single model call. Both can be healthy without
printing a line. Restarting them because a log is old can discard work, repeat
requests, and start a crash loop.

A worker can publish `waiting` just before it blocks. The supervisor gives that
heartbeat an explicit grace period. A failed health check can flag a problem
while the worker keeps its place in the queue. Only a confirmed child exit or
a failed launch schedules another start. Log timestamps never enter the decision.

```text
 worker process ---- heartbeat JSON ------+
       |             PID and session -----+--> liveness --> check / watch
       |             TCP and HTTP GET ----+         |             |
       |                                            v             |
       +--- exit code and stderr tail --> supervisor loop         |
       ^                                   |           |          |
       +--- capped restart <--- backoff <--+           v          |
                                                 SQLite WAL       |
                                                       |          |
                                                     status       |
                                                       v          v
 token calculator -------------------------> CLI and read-only MCP tools
```

## 60-second quickstart

From a local checkout, with an active virtual environment, run the following.

```sh
python -m pip install -e .
idle-supervisor init
idle-supervisor run --duration 12
idle-supervisor status --json
```

The bundled [demo worker](src/idle_aware_supervisor/demo_worker.py) works for two
seconds and waits for eight. During the run, watch for `active`, then `idle_wait`,
then `active` again, all under one PID. In a second terminal, try these commands
while the worker is running.

```sh
idle-supervisor check --json
idle-supervisor watch --iterations 4 --interval 0.5
```

When the time limit expires, the supervisor stops the child. A later check shows
`dead` and exits with code 1, even if the last heartbeat is still fresh. An
intentional stop does not add a failure. To keep the worker alive, omit
`--duration` and stop with Ctrl+C. You can also use
`python -m idle_aware_supervisor` for every command.

## CLI reference

Use `-c FILE` or `--config FILE` after any service command. The default is
`supervisor.json`. Use `--help` on a command to see its flags.

| Command | Behavior |
| --- | --- |
| `init [--state-dir DIR]` | Write a JSON sample and create its state directory. Refuses to overwrite a config. |
| `check [--json]` | Probe once. Exit 0 for all healthy, 1 for any degraded or dead service, 2 on usage or config errors. |
| `watch [--iterations N] [--interval S] [--json]` | Print initial states and subsequent changes. Iterations count polls, including quiet polls. |
| `run [--once | --duration S] [--interval S]` | Launch and supervise. One pass waits one polling interval before cleanup. |
| `status [--json]` | Read the last persisted health of each service, including stopped services. |
| `budget --context-window N SOURCE [--margin N] [--thinking-budget N] [--min-output N] [--json]` | Choose one source from `--prompt-tokens N`, `--prompt TEXT`, or `--prompt-file FILE` (UTF-8). |
| `mcp` | Serve newline-delimited JSON-RPC on stdin and stdout. |

`check` and `status` emit a JSON object with a `services` array. JSON watch mode
emits one such object per change set. `status` reads history without probing.
The observation commands leave the state directory untouched if it is absent.

## Configuration

Use [JSON](examples/supervisor.json) on Python 3.10 or newer. Files with the
`.toml` extension use [TOML](examples/supervisor.toml) on Python 3.11+.
Paths are relative to the config file's directory, which is also the working
directory of child processes. All time settings are seconds. Unknown keys,
duplicate names, and overlapping signal paths are errors.

```json
{
  "state_dir": ".idle-supervisor",
  "interval": 1,
  "stop_timeout": 5,
  "liveness": {
    "heartbeat_interval": 15,
    "idle_grace": 300,
    "stale_timeout": 60,
    "probe_timeout": 1
  },
  "backoff": {
    "base_delay": 1,
    "multiplier": 2,
    "max_delay": 60,
    "jitter": 0.1,
    "max_restarts": 5,
    "window": 60,
    "alert_cooldown": 60,
    "reset_after": 300
  },
  "services": [
    {
      "name": "queue-consumer",
      "command": ["{python}", "consumer.py"],
      "heartbeat_file": ".idle-supervisor/consumer.json",
      "liveness": {"idle_grace": 600}
    }
  ]
}
```

The top-level `services` array must be nonempty. The defaults for `state_dir`,
`interval`, and `stop_timeout` are shown above. A service can override individual
keys in the top-level `liveness` and `backoff` objects.

| Service field | Meaning |
| --- | --- |
| `name` | Required, unique, up to 128 characters. Start with a letter or digit. Subsequent characters can also include dots, underscores, and hyphens. |
| `command` | Argument array, required by `run`. The executable `{python}` expands to the current interpreter. There is no shell expansion. |
| `heartbeat_file` | Optional worker-written JSON file. A configured heartbeat is expected on every check. |
| `pid_file` | Plain positive PID or JSON record. For managed services the supervisor writes and removes this file, defaulting to `<state_dir>/<name>.pid`. Before a first launch, other live signals can establish health without a managed PID. |
| `tcp_host`, `tcp_port` | A port enables a TCP connect probe. The host defaults to `127.0.0.1`. |
| `health_url` | Optional HTTP(S) GET, for example `http://localhost:8080/health`. Only 2xx passes. Redirects are not followed. |

A service without a command can be observed through a PID, heartbeat, or probe.
For example, use `{"services":[{"name":"worker-a","tcp_port":8080}]}` with
`check` or `watch`. Only run trusted configs. Child commands inherit the environment
and health checks contact the configured hosts. Use side-effect-free health URLs.

### Worker heartbeat

Write a small JSON object with a Unix timestamp in seconds and a state of
`working`, `waiting`, or `idle`. Include optional `detail`, `pid`, and `run_id`
to explain a wait and disambiguate restarts. The following publishes a complete
file atomically.

```python
import os
import time
from pathlib import Path

from idle_aware_supervisor.supervisor import write_signal

write_signal(
    Path(os.environ["SUPERVISOR_HEARTBEAT_FILE"]),
    {
        "timestamp": time.time(),
        "state": "waiting",
        "detail": "queue empty",
        "pid": os.getpid(),
        "run_id": os.environ["SUPERVISOR_RUN_ID"],
    },
)
```

The supervisor provides `SUPERVISOR_SERVICE`, a fresh `SUPERVISOR_RUN_ID` per
launch, and `SUPERVISOR_HEARTBEAT_FILE` when configured. Send `working` when work
resumes. Refresh a wait before its grace period runs out. Keep signal files
under 64 KiB. Avoid sensitive data in details and stderr.

### Liveness decision table

A working heartbeat is fresh through `heartbeat_interval` (default 15). Waiting
and idle heartbeats are fresh through `heartbeat_interval + idle_grace`
(default 15 + 300). **A valid wait takes precedence over the usual stale timeout.**
After freshness ends, a heartbeat is late up to `stale_timeout` (default 60),
then stale. Future timestamps and mismatched identities are invalid. Probe
socket timeouts default to `probe_timeout = 1` per operation.

Apply the first matching row. Positive evidence means a live process, a
successful probe, or a fresh or late heartbeat.

| Evidence | State | Action |
| --- | --- | --- |
| Child exited, PID gone, or session mismatched | `dead` | Schedule backoff only for an owned child that exited unexpectedly. |
| No positive evidence, including a stale heartbeat alone | `dead` | Report the missing or failed signals. |
| Positive evidence plus a missing, malformed, mismatched, or stale configured signal | `degraded` | Keep the worker running. |
| Positive evidence plus a failed TCP or HTTP probe or a late heartbeat | `degraded` | Keep running. Set `degrade_on_probe_failure` or `degrade_on_late` to false to make that rule advisory. Both default to true. |
| Healthy worker reports `waiting` or `idle` | `idle_wait` | Leave it alone. |
| Other positive evidence | `active` | Continue observing. |

For example, with the defaults, a 90-second-old waiting heartbeat is healthy.
A 90-second-old working heartbeat with a live process is degraded. A confirmed
exit wins over either. A past exit code remains visible after a successful
restart without overriding fresh evidence from the new run.

The supervisor polls its own process handles. POSIX PID checks use signal zero
and treat permission denial as evidence of existence. Managed PID records
include a start time, run ID, and, on POSIX, a session ID. The monitor compares
these with the process and available heartbeat fields. A bare PID alone cannot
rule out PID reuse. Shutdown only signals processes started by the current run.

### Restart policy and health ledger

An early exit, even with code zero, counts as a failure for a long-running
service. A zero exit with duration at least `reset_after` (300) clears consecutive
failures. Failed launches use exit code 127. For failure number `n` the delay is

```text
delay = min(max_delay, base_delay * multiplier ** (n - 1))
delay = min(max_delay, delay * uniform(1 - jitter, 1 + jitter))
```

Defaults are 1 second, multiplier 2, maximum 60 seconds, and zero jitter.
Jitter is a fraction in [0, 1]. Pass a seeded `random.Random` to `Supervisor`
for repeatable jitter. The rolling cap allows `max_restarts` (5) attempts in
`window` (60) seconds, excluding the first start. Zero disables restarts.
A blocked service emits one alert per `alert_cooldown` (60) seconds. Other
services continue running.

`<state_dir>/health.sqlite` stores each state and reason, exit code, run duration,
failure streak, restart count, start and exit times, backoff deadline, and last
alert and restart times. It uses WAL, a 250 ms busy timeout, and three bounded
lock retries. Read-only queries return an empty list before the first run.
A background reader continuously drains stderr. Only the last 512 printable
characters after common credential redaction are persisted. Redaction is best
effort. Worker stdout is discarded.

SIGTERM, SIGINT, and bounded runs stop children, wait up to `stop_timeout` in
total, and force-stop stragglers. POSIX runs use an exclusive lock per state
directory. A live PID file prevents an accidental second launch.

### Workers that start helpers

On POSIX each worker has its own process group. On shutdown the supervisor
sends SIGTERM to the whole group. Helpers can finish cleanup even if the worker
exits first. At the shared `stop_timeout` deadline, the supervisor sends SIGKILL
to any remaining group members. If a worker exits unexpectedly during polling,
the supervisor sends SIGKILL to its remaining group before restarting the worker.
This keeps an old helper from competing with the replacement for the same work.

Try this in an activated environment on POSIX. The worker forks a helper that
holds a queue lock and ignores SIGTERM. After the bounded run, the final command
should print `Queue lock released` without waiting for the 30-second sleep.

```sh
(
  set -e
  demo=$(mktemp -d)
  cd "$demo"
  cat > supervisor.json <<'JSON'
{
  "stop_timeout": 0.25,
  "services": [{"name": "consumer", "command": ["{python}", "consumer.py"]}]
}
JSON
  cat > consumer.py <<'PY'
import fcntl
import os
import signal
import time

if os.fork() == 0:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    lock = open("queue.lock", "w")
    fcntl.flock(lock, fcntl.LOCK_EX)
time.sleep(30)
PY
  idle-supervisor run --duration 1
  python - <<'PY'
import fcntl

with open("queue.lock") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print("Queue lock released")
PY
)
```

Keep helpers in the worker's process group. Helpers that start a new session
or move to another group escape group cleanup. On Windows the supervisor stops
only the direct child.

## Output budget

```sh
idle-supervisor budget --context-window 8192 --prompt-tokens 6000 \
  --margin 256 --thinking-budget 1800 --min-output 512 --json
```

```text
max_tokens      = context_window - prompt_tokens - margin
visible_floor   = max(1, min_output)
thinking_tokens = min(requested_thinking, max_tokens - visible_floor)
visible_tokens  = max_tokens - thinking_tokens
```

This leaves 1,936 total output tokens, including 1,424 for thinking and 512
visible tokens. The total already includes reasoning. Negative inputs and
insufficient space for the visible floor produce an error. Margin and requested
thinking default to zero and the minimum visible answer defaults to one token.

`--prompt` and `--prompt-file` estimate `ceil(characters / 4)`. This can undercount
tokens, especially for code and multilingual text. The window guarantee applies
to the supplied count. For a hard limit, include all instructions, tool schemas,
and message overhead in an exact `--prompt-tokens` count.

## Read-only MCP tools

Launch `idle-supervisor mcp` as a stdio subprocess. Send one JSON-RPC 2.0
message per line. The server supports `initialize`, `ping`, `tools/list`, and
`tools/call`. Notifications receive no reply. Only protocol messages go to stdout.

| Tool | Arguments | Result |
| --- | --- | --- |
| `supervisor_check` | `config_path` | Live reports for all services. |
| `supervisor_status` | `config_path` | Persisted health rows. |
| `liveness_explain` | `config_path`, `service` | One report with reason, heartbeat age, detail, process, probe results, last exit code, and the effective liveness settings. |
| `output_budget` | `context_window`, one of `prompt_tokens` or `prompt`, optional `margin`, `thinking_budget`, `min_output` | Token allocation. |

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"output_budget","arguments":{"context_window":4096,"prompt_tokens":3072,"margin":128}}}
```

Results include JSON text in `content` and the same object in `structuredContent`.
Tool execution failures use `isError`. Invalid requests and unknown tools or
methods use JSON-RPC errors. No tool starts workers or writes configuration or
health records.

## Development

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
idle-supervisor --help
pytest -q
ruff check .
ruff format --check .
mypy --strict src tests
```

Tests use temporary directories, short-lived child processes, and an ephemeral
loopback listener. Where the host denies loopback binds, the HTTP tests exchange
requests over local socket pairs and simulate connection refusal.

[MIT license](LICENSE)
