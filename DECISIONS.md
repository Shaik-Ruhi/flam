# Decisions

## Atomic claiming

`queuectl.py` in `claim_job`, the `BEGIN IMMEDIATE` statement and the following `UPDATE ... WHERE id = ? AND state IN ('pending', 'failed')` are the claim boundary. `BEGIN IMMEDIATE` obtains SQLite's database-wide reserved write lock before selecting a candidate, so another process cannot start a competing write transaction between the select and update. The conditional update is a second guard. SQLite coordinates these locks across OS processes; WAL changes reader behavior, not the single-writer guarantee.

## SIGKILL recovery

1. A worker marks the job `processing` with `lease_until = now + 20` before it executes the shell command.
2. While alive, a heartbeat thread extends that lease every about 6.7 seconds.
3. `SIGKILL` terminates both threads with no cleanup, leaving the row in `processing`.
4. On the next claim attempt, any worker runs `recover_expired`, which changes jobs whose lease passed to `pending`.
5. A worker claims and runs the recovered job again.

The recovery bound is 20 seconds plus the next worker poll (0.2 seconds), well under 60 seconds. This is at-least-once execution: if a process dies after the external command has had side effects but before recording completion, the command can run again. Exactly-once effects need idempotent job commands or application-level deduplication.

## DLQ retry attempts

`dlq retry` resets `attempts` to zero. Manual retry represents a new operator-approved attempt cycle, so it should receive the full retry budget; retaining attempts would usually immediately return the job to the DLQ. The original timestamps remain available only as the job's creation time; production systems could add an attempt-history table.

## Cross-process stop

Workers register database rows and `worker stop` sets `stop_requested` in all rows. Each worker polls its own flag between jobs, then exits only after its current command finishes. I rejected PID files plus signals because stale PIDs can be reused and signal permissions/platform behavior complicate the CLI. I also rejected a control socket because its lifecycle after abrupt crashes creates another recovery problem. The DB is already the shared, durable coordination point.

## Adding priorities

Persistence, leases, atomic claiming, retry scheduling, DLQ, and worker shutdown survive unchanged. The candidate query's `ORDER BY created_at, id` would become `ORDER BY priority DESC, created_at, id`, and the ready-job index would add `priority`. The job schema, enqueue validation, list output, and migration would need a `priority` field. Fairness/starvation policy is new work; continuous high-priority traffic can otherwise starve lower priorities.
