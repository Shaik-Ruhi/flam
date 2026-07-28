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

## Deployment (Docker on a VPS / VM)

This project is a CLI-based worker (queuectl) and is intended to run as a foreground worker process. Vercel and similar serverless/static hosts are not appropriate for this kind of background job runner. The recommended deployment approach is to run it inside a container on a VPS/VM (DigitalOcean, EC2, etc.).

Quick start (build and run locally):

```bash
# build image
docker build -t queuectl:latest .

# create a local directory to hold the SQLite DB
mkdir -p ./data

# run one worker (DB stored in ./data/.queuectl.db)
docker run --rm -v "$PWD/data":/data queuectl:latest
```

Using docker-compose (recommended for a simple host):

```bash
# start a single worker in the background
docker-compose up -d --build

# scale to N workers (requires docker-compose v2 or use multiple containers)
docker-compose up -d --scale queuectl=3
```

Notes and recommendations:

- The container stores the SQLite database at /data/.queuectl.db. Mount a host directory (as shown above) so the DB persists.
- If you need multiple machines to process jobs concurrently, switch to a networked database (Postgres, MySQL, or another service) — SQLite requires a shared filesystem and is only safe for processes on the same host.
- To run as a long-lived service on a VPS, consider running the container via systemd, Docker Compose as a service, or a container orchestration platform (Docker Swarm, Kubernetes).

Example systemd unit (on the host) — edit as needed and place in /etc/systemd/system/queuectl.service:

```ini
[Unit]
Description=QueueCTL worker
After=docker.service

[Service]
Restart=always
ExecStart=/usr/bin/docker run --rm --name queuectl -v /srv/queuectl/data:/data queuectl:latest
ExecStop=/usr/bin/docker stop -t 10 queuectl

[Install]
WantedBy=multi-user.target
```

If you want, I can:

- Add a GitHub Actions workflow to build the image and push to a container registry (GitHub Container Registry, Docker Hub) so you can deploy on your VPS more easily.
- Create a small systemd unit or cloud-init example tailored to a specific provider (DigitalOcean, AWS EC2).
- Create a Docker image that uses a non-root user before shipping.

Which of the above would you like next?

## Automated GitHub Actions deploy (what was added)

A GitHub Actions workflow has been added at .github/workflows/build-and-deploy.yml that does the following when you push to main (or when manually triggered):

- Builds a Docker image and pushes it to GitHub Container Registry (GHCR) as ghcr.io/<your-org-or-username>/flam:latest
- SSHs to your VPS and runs commands to pull the image and run it as a long-lived Docker container.

Required repository secrets (add these in GitHub > Settings > Secrets & variables > Actions):

- SSH_HOST — the public IP or hostname of your VPS
- SSH_USER — SSH username (e.g., ubuntu)
- SSH_PORT — SSH port (usually 22)
- SSH_PRIVATE_KEY — the private key for the SSH_USER (PEM format). Make sure the corresponding public key is installed in ~/.ssh/authorized_keys for SSH_USER on the VPS.

Also ensure the workflow has permission to write packages (in repository Settings > Actions > General > Workflow permissions, enable "Read and write permissions" or set permissions: packages: write in the workflow — already set in the workflow file).

After adding the secrets, a push to main will build the image and deploy automatically.

If you want, I can:

- Create the GitHub secrets for you if you give me the values here (you should add them yourself for security — I can guide you), or
- Create a second workflow that only builds the image and pushes it (so you can pull manually), or
- Harden the deployment (run container as non-root user, add healthchecks, add log rotation).

Which would you like next?
