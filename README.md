# QueueCTL

A CLI-based durable background job queue using Python and SQLite. It supports multiple workers from separate terminals, retry backoff, a DLQ, and crash recovery.

## Setup

Requires Python 3.10+. On Unix-like shells:

```bash
chmod +x queuectl
./queuectl enqueue '{"id":"hello","command":"echo Hello World"}'
./queuectl worker start
```

On Windows use `python queuectl.py` in place of `./queuectl`. Queue data is stored in `.queuectl.db` in the current directory. Set `QUEUECTL_DB=/path/to/queue.db` to use a different location.

## Commands

```bash
queuectl enqueue '{"id":"job1","command":"sleep 2"}'
queuectl worker start
queuectl worker start --count 3       # start three foreground worker processes
queuectl worker stop                  # asks all live workers to stop after current job
queuectl status
queuectl list --state completed --json
queuectl dlq list
queuectl dlq retry job1
queuectl config set max-retries 3
queuectl config set backoff-base 2
```

`worker start` intentionally runs in the foreground. `SIGINT`/`SIGTERM` finish an in-flight shell command, then exit. `list --json` emits only a JSON array on stdout.

## Architecture

SQLite is the shared durable store. Workers use `BEGIN IMMEDIATE` plus a guarded state update to claim one job. A processing job has a 20-second lease; its worker renews the lease while the shell command runs. Any worker that polls the queue returns an expired lease to `pending`, so an uncleanly killed worker cannot strand a job. SQLite WAL mode lets readers run while workers coordinate writes.

Failed jobs enter `failed` with `available_at = now + backoff_base ** attempts`, then become `dead` after `max_retries` completed failures. Configured max retries are copied into a job at enqueue time; backoff base is read at failure time, so it affects future retry scheduling.

## Testing

```bash
python -m unittest discover -s tests -v
```

The tests cover completion, retry/DLQ behavior, parallel workers, and a killed worker's expired lease recovery.

## Demo recording

Add your demo recording link here before submission.
