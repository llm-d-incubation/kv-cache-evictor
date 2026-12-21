# Filesystem KV-cache evictor

This backend is a Linux Go service. It watches a cache on a mounted filesystem, removes cold `.bin` blocks when the filesystem reaches a high-water mark, and stops when usage falls below a low-water mark. It can also remove empty cache directories and publish `BlockRemoved` events over ZMQ.

The service does not create or mount a PersistentVolumeClaim. The workload must provide the mount and cache root; the service waits for them to appear.

## Current scope

This implementation is customized for vLLM's filesystem cache layout,
metadata, and storage-event contract. SGLang, Mooncake, and other cache
formats are not supported yet; add their layout and event rules as separate
backend or adapter work.

## Code layout

```text
filesystem/
├── cmd/
│   └── pvc-evictor/       Service entry point
├── deploy/                Kustomize and Helm deployment flavors
└── internal/
    ├── cleaner/           Empty-directory cleanup
    ├── config/            Flags, environment variables, and validation
    ├── crawler/           Cache scanning and queueing
    ├── deleter/           File deletion and optional event publishing
    ├── disk/              Linux filesystem usage
    ├── events/            ZMQ storage-event publishing
    ├── filemeta/          File and directory metadata
    ├── pending/           Paths waiting for deletion
    ├── service/           Worker startup and shutdown orchestration
    └── tmpfiles/          Stale temporary-file recognition and cleanup
```

## Cache layout

The scanner handles two cache layouts.

A cold `.bin` file is a `.bin` file whose access time is at least `FILE_ACCESS_TIME_THRESHOLD_MINUTES` old.

### Current vLLM filesystem layout

The current vLLM `FileMapper` writes the model base directory and rank directories as siblings:

```text
<cache-root>/
├── my-model_abc123/          # <model-base>
│   └── config.json
├── my-model_abc123_r0/
│   └── 9f8/                  # first hash bucket
│       └── 6d_g0/            # second hash bucket and group
│           └── <block-hash>.bin
└── my-model_abc123_r1/
    └── ...
```

`my-model_abc123` is the safe model name plus a digest of the filesystem configuration.

### Legacy recursive layout (cleanup-only)

Older Python filesystem caches used this nested layout:

```text
<cache-root>/
└── my-model/
    └── block_size_<n>_blocks_per_file_<n>/
        └── tp_<n>_pp_size_<n>_pcp_size_<n>/
            └── rank_0/
                └── <dtype>/
                    └── abc/           # first hash bucket
                        └── de_g0/     # second hash bucket and group
                            └── <block-hash>.bin
```

This layout has no `config.json`, so it has no model metadata for a `BlockRemoved` event.
The evictor will remove its cold `.bin` files only when `STORAGE_EVENTS_ENDPOINT` is empty.  Otherwise, deleting one would leave llm-d-router's storage-tier index stale, so a request could be routed expecting a cache hit that no longer exists.
When storage events are required, it keeps these files on disk to avoid deleting a block without publishing its removal.

The first hex bucket is assigned to crawler workers by its value modulo 16.
`HEX_BUCKET_LEN` must match the first-bucket name length used by the cache and must be between 2 and 4.
The default is 3.

Files whose access time is newer than `FILE_ACCESS_TIME_THRESHOLD_MINUTES` are protected from deletion.

## Settings

| Environment variable | Flag | Default | Purpose |
| --- | --- | ---: | --- |
| `PVC_MOUNT_PATH` | `--pvc-mount-path` | `/kv-cache` | Filesystem path that contains the PVC |
| `CACHE_DIRECTORY` | `--cache-directory` | `kv/model-cache/models` | Cache root below `PVC_MOUNT_PATH` |
| `CLEANUP_THRESHOLD` | `--cleanup-threshold` | `85.0` | Mounted-filesystem usage percentage that starts cold `.bin` file deletion |
| `TARGET_THRESHOLD` | `--target-threshold` | `70.0` | Mounted-filesystem usage percentage that stops cold `.bin` file deletion |
| `DRY_RUN` | `--dry-run` | `false` | Log a snapshot of deletion candidates and retain cache files and directories |
| `LOG_LEVEL` | `--log-level` | `INFO` | `DEBUG`, `INFO`, `WARNING`, or `ERROR` |
| `NUM_CRAWLER_PROCESSES` | `--num-crawler-processes` | `8` | Crawler workers; must be a power of two from 1 to 16 |
| `LOGGER_INTERVAL_SECONDS` | `--logger-interval-seconds` | `0.5` | Filesystem usage check interval; decimal seconds are allowed |
| `FILE_QUEUE_MAXSIZE` | `--file-queue-max-size` | `10000` | Maximum file-path queue capacity while deletion is on |
| `FILE_QUEUE_MIN_SIZE` | `--file-queue-min-size` | `1000` | File-path queue depth maintained while deletion is off |
| `DELETION_BATCH_SIZE` | `--deletion-batch-size` | `100` | Files handled per cold `.bin` file or temporary-file deletion batch |
| `DELETION_MAX_FILES_PER_SECOND` | `--deletion-max-files-per-second` | `0.0` | Maximum combined cold `.bin` file and temporary-file deletion rate; zero means unlimited |
| `FILE_ACCESS_TIME_THRESHOLD_MINUTES` | `--file-access-time-threshold-minutes` | `60.0` | Minimum access age for cold `.bin` deletion; decimal minutes are allowed |
| `HEX_BUCKET_LEN` | `--hex-bucket-len` | `3` | First hex-bucket directory name length |
| `ENABLE_DIR_CLEANUP` | `--enable-dir-cleanup` | `true` | Remove eligible empty cache directories |
| `DIR_CLEANUP_TTL_SECONDS` | `--dir-cleanup-ttl-seconds` | `120.0` | Empty-directory quiet period; decimal seconds are allowed |
| `ENABLE_TMP_CLEANUP` | `--enable-tmp-cleanup` | `false` | Remove stale `<block-hash>.bin_<random-or-uuid>.tmp`, `.o_direct_probe_<random>.tmp`, `.xattr_probe_<random>.tmp`, and `.gds_probe_<uuid>.tmp` files |
| `TMP_FILE_MIN_AGE_MINUTES` | `--tmp-file-min-age-minutes` | `1440.0` | Minimum temporary-file mtime age; 1440 minutes is 24 hours, and decimal minutes are allowed |
| `LOG_FILE_PATH` | `--log-file-path` | empty | Additional append-only log file |
| `STORAGE_EVENTS_ENDPOINT` | `--storage-events-endpoint` | empty | ZMQ endpoint for `BlockRemoved` events |
| `FS_HEALTH_POD_IDENTIFIER` | `--fs-health-pod-identifier` | `SHARED_STORAGE` | Source identity in the `FSHealth` event topic |
| `FS_HEALTH_PVC_NAMESPACE` | `--fs-health-pvc-namespace` | empty | Kubernetes namespace of the cache PVC |
| `FS_HEALTH_PVC_NAME` | `--fs-health-pvc-name` | empty | Name of the cache PVC |
| `FS_HEALTH_PROBE_INTERVAL_SECONDS` | `--fs-health-probe-interval-seconds` | `30.0` | How often the current filesystem health state is published |
| `FS_HEALTH_PROBE_TIMEOUT_SECONDS` | `--fs-health-probe-timeout-seconds` | `5.0` | Probe timeout before filesystem health is reported as degraded |
| `FS_HEALTH_RESET_TIMEOUT_SECONDS` | `--fs-health-reset-timeout-seconds` | `300.0` | Maximum wait for filesystem cache cleanup |

`TARGET_THRESHOLD` must be lower than `CLEANUP_THRESHOLD`. The cache directory must be a relative path below `PVC_MOUNT_PATH`.
`CLEANUP_THRESHOLD` and `TARGET_THRESHOLD` are percentages of the mounted filesystem’s usable capacity, not of `PVC.spec.resources.requests.storage`.
`FILE_QUEUE_MAXSIZE` keeps the upstream environment-variable name for compatibility; its flag is `--file-queue-max-size`.

Time settings accept decimal values. For example, `TMP_FILE_MIN_AGE_MINUTES=0.5` means 30 seconds.
`TMP_FILE_MIN_AGE_MINUTES=0` and negative values are invalid when cleanup is enabled because a newly created temporary file would be eligible immediately.
The positive age is the safety margin; mtime age still cannot prove that a writer is gone.

The service uses two filesystem timestamps:

- `atime`: last access time. Cold `.bin` cleanup protects files accessed within `FILE_ACCESS_TIME_THRESHOLD_MINUTES`.
- `mtime`: last modification time. Temporary-file cleanup removes files whose last write is at least `TMP_FILE_MIN_AGE_MINUTES` old.

The service does not use `ctime`.

`DRY_RUN` does not run the final access-time post-check that real deletion performs after a file leaves the queue.
Its cold-file batch count is a snapshot of files selected as cold during discovery. If a file becomes hot before the real deletion post-check, the file is not deleted.

When `ENABLE_TMP_CLEANUP` is enabled, the service removes only stale
- `<block-hash>.bin_<random>.tmp`
- `<block-hash>.bin_<uuid>.tmp`
- `.o_direct_probe_<random>.tmp`
- `.xattr_probe_<random>.tmp`
- `.gds_probe_<uuid>.tmp` regular files. Cleanup uses file mtime, runs without disk pressure,
honors `DRY_RUN`, and does not publish `BlockRemoved` events for temporary files.
Probe files are handled by one crawler to avoid races.

## Storage events

When `STORAGE_EVENTS_ENDPOINT` is empty, the service is in disk-cleanup-only mode: cold `.bin` deletion runs without `BlockRemoved` events and does not require a model's `config.json`.
This mode assumes no consumer keeps a storage-tier routing index for these blocks.

Precise-prefix storage-tier routing requires both event types.
Configure llm-d-router to consume KV events with `kv-events-source`,
`precise-prefix-cache-producer`, and `prefix-cache-scorer`; enable the vLLM
filesystem backend's `BlockStored` events with `kv_connector_extra_config.enable_events` and
`kv_connector_extra_config.storage_events_endpoint`; and set the evictor's `STORAGE_EVENTS_ENDPOINT`
so it publishes `BlockRemoved`.
The router EPP must be able to subscribe to both publishers.
Do not leave `STORAGE_EVENTS_ENDPOINT` empty in this deployment: cleanup can remove files
without removal events, and the router storage-tier index can retain blocks that no longer exist.

When `STORAGE_EVENTS_ENDPOINT` is set, the service opens a ZMQ PUB socket and publishes events after successful deletions.
The `BlockRemoved` topic is `kv@SHARED_STORAGE@<model-name>`. The model name is read from the model's `config.json` file.
If that metadata cannot be read after retries, the service skips that model's `.bin` files until the metadata is readable.
It reads that model's `config.json` again after 30 seconds when another block from that model is a deletion candidate.
Events for other models are not affected.
If the publisher cannot start, the service stops so the Pod can restart and retry it.
Eligible `.bin` files stay on disk until the publisher starts.

The same socket also publishes `FSHealth` events on
`kv@<FS_HEALTH_POD_IDENTIFIER>@_filesystem_health`; the default identifier is
`SHARED_STORAGE`.
The event body is:

```json
[
  "FSHealth",
  "filesystem",
  "shared_storage",
  "<state>",
  {
    "pvc_namespace": "<namespace>",
    "pvc_name": "<pvc-name>"
  }
]
```

`state` is `functional`, `degraded`, or `recovering`. A probe
writes, syncs, reads, and removes a temporary file. If the probe does not
finish within `FS_HEALTH_PROBE_TIMEOUT_SECONDS`, the evictor publishes
`degraded` immediately and repeats it while the blocked probe remains
outstanding. After a degraded state, the first two successful probes publish
`recovering`; the third successful probe publishes `functional` and starts
filesystem cache cleanup at the same time. The crawler, deleter, folder
cleaner, and activator stop when the filesystem becomes degraded and remain
stopped during and after cleanup. If cleanup does not finish within
`FS_HEALTH_RESET_TIMEOUT_SECONDS`, it remains a local cleanup failure; the
filesystem health event is not changed.
The health runner starts before the mount and cache-root waits, so an
unavailable cache at startup is also reported as `degraded`.

ZMQ `tcp://` event publishing is not encrypted or authenticated. It is disabled by default.
In standalone mode, set `events.networkPolicy.enabled` and list the subscriber pods in `events.networkPolicy.from`.
Kubernetes combines the ingress allowed by every NetworkPolicy that selects the evictor Pod, so check all matching policies.
A NetworkPolicy does not encrypt traffic; use service-mesh mTLS or a TLS proxy when the cluster network is not trusted.
In sidecar mode, bind the publisher to loopback when the subscriber is in the same Pod.

## Development

### Run locally

Run these commands from the repository root:

```sh
make build
./filesystem/bin/pvc-evictor
```

The default mount path is `/kv-cache`, and the default cache root is `/kv-cache/kv/model-cache/models`. Override settings with command-line flags or environment variables. Environment variables take precedence over flags.

#### Example 1: Cold `.bin` cleanup

This is the main evictor flow. Deletion starts when mounted-filesystem usage reaches `CLEANUP_THRESHOLD`, and stops when usage falls to `TARGET_THRESHOLD`. Final `.bin` files newer than `FILE_ACCESS_TIME_THRESHOLD_MINUTES` are protected.

```sh
PVC_MOUNT_PATH=/mnt/kv-cache \
CACHE_DIRECTORY=models \
CLEANUP_THRESHOLD=85.0 \
TARGET_THRESHOLD=70.0 \
FILE_ACCESS_TIME_THRESHOLD_MINUTES=60.0 \
./filesystem/bin/pvc-evictor
```

#### Example 2: Enable stale temporary-file cleanup

Temporary-file cleanup is opt-in and independent of disk pressure. It uses file `mtime`, not access time. Start with `DRY_RUN=true` to check which files would be removed.

```sh
PVC_MOUNT_PATH=/mnt/kv-cache \
CACHE_DIRECTORY=models \
ENABLE_TMP_CLEANUP=true \
TMP_FILE_MIN_AGE_MINUTES=1440.0 \
DRY_RUN=true \
./filesystem/bin/pvc-evictor
```

`DRY_RUN=true` logs a snapshot of eligible files and retains cache files and directories. After checking the reported files, either remove `DRY_RUN=true` or set it to `false`; `false` is the default.

#### Example 3: Debug a dry run

`LOG_LEVEL=DEBUG` shows internal crawler counters such as `queueSize`, `skippedHot`, `statErrors`, and per-file temporary-file dry-run decisions. A smaller worker count, batch size, and deletion rate make local testing easier to observe.

```sh
PVC_MOUNT_PATH=/mnt/kv-cache \
CACHE_DIRECTORY=models \
LOG_LEVEL=DEBUG \
ENABLE_TMP_CLEANUP=true \
TMP_FILE_MIN_AGE_MINUTES=60.0 \
DRY_RUN=true \
LOGGER_INTERVAL_SECONDS=1.0 \
NUM_CRAWLER_PROCESSES=2 \
DELETION_BATCH_SIZE=10 \
DELETION_MAX_FILES_PER_SECOND=10.0 \
./filesystem/bin/pvc-evictor
```

The service waits up to 60 seconds for the mount path and up to 5 minutes for the cache root.
It exits if either path does not appear.

### Validation

Run the complete local validation set from the repository root:

```sh
make verify
```

Individual targets are also available:

```sh
make fmt-check  # Check gofmt output
make test       # Run Go tests
make lint       # Run the pinned golangci-lint version
make build      # Build filesystem/bin/pvc-evictor
make image      # Build the container image
make chart-lint # Lint the Helm chart
make chart-render # Render the Helm chart
make kustomize-render # Render standalone Kustomize manifests
```

`make lint` downloads the pinned `golangci-lint` module when it is not already in the Go module cache.
`make image` uses Podman by default; set `CONTAINER_ENGINE=docker` to use Docker.

## Deployment

Kustomize provides the standalone Deployment. Helm provides standalone mode
and a sidecar container template for vLLM.

- Standalone mode runs one evictor Pod against an existing PVC.
- Sidecar mode runs the evictor container in the same Pod as vLLM.
- You must create the PVC before installing; neither method creates it.

See [deploy/README.md](deploy/README.md) for mode, settings, and install
commands.
