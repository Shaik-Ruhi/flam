FROM python:3.11-slim

WORKDIR /app

# Copy source
COPY . /app

# Make the CLI executable and ensure pip is available
RUN chmod +x queuectl.py \
    && python -m pip install --no-cache-dir --upgrade pip

# Store the SQLite DB on a mounted volume so it survives container restarts
ENV QUEUECTL_DB=/data/.queuectl.db
VOLUME /data

# Default command: run one foreground worker. Override at runtime to enqueue or run other commands.
ENTRYPOINT ["python", "/app/queuectl.py"]
CMD ["worker", "start", "--count", "1"]
