# Monitor remote

The agent running on each monitored host. It collects CPU, RAM, and disk usage,
manages a local SQLite buffer, and delivers measurements and application logs
to [central](../monitor-central/README.md).

## Requirements

- Go 1.26+ and a C compiler, with **`CGO_ENABLED=1`** for SQLite.
- A host registered in central and its API key.
- A persistent, writable path for the SQLite buffer (private to the agent) and
  for the agent socket that the monitored applications use.

## Setup and run

Run these commands from `monitor-remote/`:

```sh
cp .env.example .env
chmod 600 .env
```

Edit `.env`:

```env
CENTRAL_GRPC_URL=http://localhost:3334
HOST_API_KEY=replace-with-the-key-from-central
SQLITE_PATH=remote-monitor.db
AGENT_SOCKET=monitor-agent.sock
COLLECTION_INTERVAL=30s
STATS_POST_INTERVAL=30s
ERROR_POST_INTERVAL=10s
APP_WATCH_INTERVAL=5s
DISK_PATH=/
SENT_RETENTION_DAYS=7
CLEANUP_INTERVAL=1h
CLEANUP_BATCH_SIZE=1000
BUFFER_MAX_MB=512
BUFFER_HARD_MAX_MB=1024
BUFFER_CHECK_INTERVAL=10s
```

`CENTRAL_GRPC_URL` is central's gRPC ingestion endpoint (`GRPC_PORT`, not the
dashboard port). Use `https://` when central is outside localhost/loopback; the
default port is then 443. An absolute `SQLITE_PATH`
is convenient when applications run from different working directories.
Environment variables override `.env` values.

Start the agent:

```sh
CGO_ENABLED=1 go run ./cmd/agent
```

The agent initializes SQLite from its embedded `database/schema.sql`, opens the
agent API socket, and starts independent workers: the agent API, collection
(with a startup measurement), delivery, application watch, cleanup and the
buffer limit.
Stop it with **Ctrl+C**.

To initialize only the buffer, without starting the agent (applications do not
need it: they call the agent API, and wait while it is down):

```sh
CGO_ENABLED=1 go run ./cmd/seed/main
```

## Timing and delivery

| Setting | Default | Accepted range |
| --- | --- | --- |
| `COLLECTION_INTERVAL` | 30s | 5s–1h |
| `STATS_POST_INTERVAL` | 30s | 5s–1h |
| `ERROR_POST_INTERVAL` | 10s | 1s–30s |
| `APP_WATCH_INTERVAL` | 5s | 1s–1m |

Intervals are waits after completed cycles. Error delivery polls SQLite; SDK
writes do not notify the agent. Each delivery cycle flushes its starting backlog
**newest first, up to 100 records per gRPC request**, without waiting between
batches. New writes during a flush enter the next cycle. Large payloads are
split to respect the contract's 1 MiB message limit. The contract and its error
codes live in [monitor-api](https://github.com/ads-iscte-rg-ja/monitor-api).

- Valid acknowledgements mark records delivered; failures leave them pending.
- Each statistics cycle reports a snapshot of the buffer with its batches
  ([ADR-0010](https://github.com/ads-iscte-rg-ja/monitor-platform/blob/main/docs/adr/0010-estado-do-buffer-e-health-ready.md)):
  pending and quarantined records, age of the oldest pending one, paused
  delivery, size and drops by level. Central shows it and can alert on
  quarantined records. If the snapshot cannot be taken, statistics go without it.
- Temporary failures retry with backoff and respect central's `RetryInfo`.
- Credential and contract failures (`UNAUTHENTICATED`, `PERMISSION_DENIED`, a
  rejection that names no record) pause delivery without stopping the agent
  ([ADR-0011](https://github.com/ads-iscte-rg-ja/monitor-platform/blob/main/docs/adr/0011-remote-retoma-sem-reinicio.md)).
  While paused, one probe of a single record runs every 5 minutes; when central
  accepts it (or validates and rejects that record), delivery resumes at once.
  Pause and resume appear in the agent log.
- After regenerating the host key in central, update `HOST_API_KEY` in `.env`
  and send `SIGHUP` (`kill -HUP <pid>`): the agent reloads the key and probes at
  once. A key set in the process environment keeps precedence over `.env`. Other
  settings still need a restart.
- Invalid individual records retain their payload and a quarantine reason taken
  from the contract's stable rejection code, never from central's message text.
- Delivered records, and application instances that ended, are cleaned after seven days by default. Set
  `SENT_RETENTION_DAYS=0` to disable cleanup. Pending and quarantined records are
  never deleted by cleanup; only the buffer limit below can remove them.

## Buffer limit

The buffer has a size limit so that a burst of logs while central is down cannot
fill the host's disk ([ADR-0009](https://github.com/ads-iscte-rg-ja/monitor-platform/blob/main/docs/adr/0009-buffer-do-remote-com-limite.md)).
The size is the space in use inside the SQLite file (pages minus free pages).

| Setting | Default | Accepted range |
| --- | --- | --- |
| `BUFFER_MAX_MB` | 512 | 1–1048576 MiB |
| `BUFFER_HARD_MAX_MB` | twice `BUFFER_MAX_MB` | ≥ `BUFFER_MAX_MB` |
| `BUFFER_CHECK_INTERVAL` | 10s | 1s–5m |

At start and after each interval the agent checks the size. Records are always
removed oldest first, in short transactions of 500 records:

1. Above `BUFFER_MAX_MB`, down to 90 % of it: delivered records (not a loss),
   then pending **INFO**, **WARN** and machine statistics.
2. Only if still above `BUFFER_HARD_MAX_MB`, down to 90 % of it: quarantined
   records, then **ERROR**, **CRITICAL** and **PANIC**. The agent then writes a
   CRITICAL log (`app_name = monitor-remote`) with what it dropped; it reaches
   central like any log and triggers `error_level` alert rules.

Every dropped record is counted by level (or `machine_stat`) in the
`buffer_drops` table, in the same transaction that removes it, and each cycle
that drops records writes a line to the agent log. Between two checks the buffer
can exceed the limit by what applications write in one interval. The SQLite
file does not shrink; freed space is reused.

## Connect applications

Applications reach the agent through its **agent API**: a local gRPC service on a
Unix socket ([ADR-0026](https://github.com/ads-iscte-rg-ja/monitor-platform/blob/main/docs/adr/0026-grpc-local-entre-sdk-e-remote.md);
contract `monitor.agent.v1` in [monitor-api](https://github.com/ads-iscte-rg-ja/monitor-api)).
Use the [Go SDK](../monitor-go-sdk/README.md); the
[hello-world example](../monitor-hello-world/README.md) shows it. Applications
need neither the central address nor the host key, and never see the SQLite
buffer, which is private to the agent.

| Setting | Default | Notes |
| --- | --- | --- |
| `AGENT_SOCKET` | `monitor-agent.sock` (in the working directory) | absolute path up to 103 bytes; created with mode 0660 |

Access is by the socket's permissions: run applications as the agent's user or
in its group. At start the agent replaces a socket left by a previous run, and
refuses to start if another kind of file is at that path. An application in a
container mounts the socket's directory.

The agent API validates each record with the same rules as delivery to central
(sizes, JSON, UTF-8, event time, and what central's PostgreSQL can store: no NUL
character, and in the metadata no `\u0000`, no unpaired UTF-16 surrogate and no
number outside `numeric`), so a record it accepts is always deliverable, and
answers `INVALID_ARGUMENT` with the reason otherwise. Each instance numbers
its records, and a resent number is acknowledged as a duplicate: a record is
stored once.

Applications that use the SDK are also watched for deaths they cannot report
([ADR-0024](https://github.com/ads-iscte-rg-ja/monitor-platform/blob/main/docs/adr/0024-detecao-de-falhas-das-aplicacoes.md)).
Registration records each instance, with its SDK name and version, in the
`app_instances` table. At start and every `APP_WATCH_INTERVAL`, the agent checks
each running instance:

1. The runtime wrote its crash output to `<SQLITE_PATH>.crash/<id>.log`, the
   file named at registration (an unrecovered panic or a fatal error): the
   instance ends as **crashed** and a **PANIC** log `application crashed: …`
   carries the crash output as its stack trace (`metadata.kind = "app_crash"`).
   The file is removed once the log is queued. The directory is setgid and group
   writable, so applications in the agent's group can create their file.
2. The process is gone (PID absent, a zombie, or reused by another process): the
   instance ends as **lost** with a **CRITICAL** log (`metadata.kind =
   "app_lost"`, `reason = "process_gone"`). The PID is only checked when the
   agent sees the application's PID namespace (not across containers).
3. No lease renewal for three lease periods (30 s by default), counted from the
   agent's own start at the earliest, since nobody can renew while it is down:
   **lost**, with `reason = "lease_expired"`.

The state change and the log are one transaction, so a death is reported once,
even if the agent stops halfway. A death while the agent is stopped is found at
its next start. These logs reach central like any other and trigger
`error_level` alert rules. An application that ends with `Close` is not reported.

The conformance suite in [monitor-platform/conformance](https://github.com/ads-iscte-rg-ja/monitor-platform/tree/main/conformance)
runs the SDKs against a real agent.

Keep this file across restarts. There are no SQLite migrations or automatic
resets; incompatible buffers are rejected. A fresh independent buffer needs a
fresh registered host identity because central deduplicates its source IDs.

Central owns availability checks. Configure an optional application health URL
there, or a last-contact timeout long enough for your reporting intervals.

The end-to-end tests (central unavailable, invalid or revoked key, quarantine)
live in [monitor-platform/e2e](https://github.com/ads-iscte-rg-ja/monitor-platform/tree/main/e2e)
and run nightly.
