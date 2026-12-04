# Implementation Plan

Dec 1, 2026 · Companion to [PLAN.md](PLAN.md) (revision 2)

PLAN.md says *what* the system is and *why*. This file says *what gets built, in what order, and how each piece is proven done*. Work is split into batches; each batch is one reviewable unit (a branch or a short series of commits) that leaves the repo in a working, tested state.

## How to read this

Every batch has:

- **Scope**: the packages and files it adds
- **Depends on**: batches that must land first
- **Done when**: a command that passes, not a feeling
- **Estimate**: hours at your pace, to map batches onto 8 to 10 hour weeks

Each item is also tagged by who can finish it:

- **[code]**: can be written and verified end to end in a coding session (unit tests, integration tests, local Docker runs)
- **[you]**: needs you: installing software, judging video output, recording numbers on a quiet machine, the demo video, the resume

## Environment status (checked Dec 1, 2026)

| Need | Status | Action |
| --- | --- | --- |
| Go (latest stable) | Missing | `brew install go` |
| Docker daemon | Client installed, daemon not running | Start Docker Desktop; set its memory to at least 12 GB (24 GB machine) |
| ffmpeg | Missing | `brew install ffmpeg` (used to generate test video; containers bring their own) |
| buf (protobuf codegen) | Missing | `brew install bufbuild/buf/buf` |
| Python | 3.14 on the host | No action: the detection worker runs in a `python:3.12-slim` container, where ONNX Runtime wheels are reliable |
| Hardware | Apple M4 Pro, 14 cores, 24 GB | Enough for 3 gateways + data tier + 300+ synthetic cameras. All images must be arm64 (SeaweedFS, Postgres, etcd, NATS, Toxiproxy, MediaMTX all are) |

Also: `receipts/` and `review-receipts/` are untracked tool output in the repo root. Batch 0 adds them to `.gitignore`.

## Batch map

```mermaid
flowchart LR
    B0["B0 Setup"] --> B1["B1 Walking skeleton"]
    B1 --> B2["B2 Durable edge + verifier"]
    B2 --> B3["B3 Real RTSP source"]
    B2 --> B4["B4 Chaos harness + fleet"]
    B4 --> B5["B5 Backpressure + data-tier outages"]
    B5 --> B6["B6 Membership + routing"]
    B6 --> B7["B7 Failpoints, reconciler, failover"]
    B2 --> B8["B8 Outbox + NATS"]
    B8 --> B9["B9 Detection worker + query API"]
    B7 --> B10["B10 Benchmarks + packaging"]
    B9 --> B10
```

| Batch | PLAN.md phase | Estimate | Core or optional |
| --- | --- | --- | --- |
| B0 Setup | n/a | 2 h | Core |
| B1 Walking skeleton | Week 1 | 8 h | Core |
| B2 Durable edge + verifier | Week 2 | 10 h | Core |
| B3 Real RTSP source | Week 2 | 4 h | Core (small) |
| B4 Chaos harness + fleet | Week 3 | 7 h | Core |
| B5 Backpressure + data-tier outages | Week 4 | 7 h | Core |
| B6 Membership + routing | Weeks 5 to 6 | 9 h | Core |
| B7 Failpoints, reconciler, failover | Weeks 5 to 6 | 8 h | Core |
| B8 Outbox + NATS | Week 7 | 5 h | Optional |
| B9 Detection worker + query API | Week 7 | 6 h | Optional |
| B10 Benchmarks + packaging | Week 8 | 9 h | Core |
| **Total** | | **75 h** | 64 h without B8 and B9 |

B3 and B8 depend only on B2, so they can move earlier if you want a break from the distributed-systems work. If time runs short, cut B9 first, then B8 (as PLAN.md says).

## Repository layout

Settled now so every batch knows where its code goes.

```
.
├── go.mod                         module github.com/phantomsk/video-ingestion-pipeline
├── Makefile                       up, down, test, itest, chaos, bench, demo, proto
├── proto/ingest/v1/ingest.proto
├── gen/ingest/v1/                 generated code, committed (no buf needed to build)
├── cmd/
│   ├── agent/                     one process can run N cameras (--cameras N)
│   ├── gateway/
│   ├── segctl/                    list and download stored segments (dev tool)
│   └── verifier/
├── internal/
│   ├── agent/
│   │   ├── source/                Source interface; synthetic and rtsp implementations
│   │   ├── seqstore/              persisted next_seq
│   │   ├── queue/                 durable on-disk FIFO
│   │   ├── uploader/              retry loop, error classification, routing
│   │   └── ledger/                append-only log of recorded segments
│   ├── gateway/
│   │   ├── server/                gRPC handlers
│   │   ├── ingest/                PUT then INSERT; the core write path
│   │   ├── admission/             concurrency cap, token buckets
│   │   ├── ownership/             owner check, liveness, gap tracking
│   │   ├── reconciler/
│   │   └── outbox/                relay
│   ├── membership/                etcd leases + rendezvous hashing
│   ├── objstore/                  S3 client (aws-sdk-go-v2), key layout
│   ├── db/                        pgx pool, queries
│   ├── failpoint/
│   ├── metrics/
│   └── segment/                   segment metadata and ID rules, shared by all of the above
├── migrations/                    numbered .sql files (embedded with go:embed)
├── worker/                        Python detection worker + Dockerfile
├── chaos/                         scenario tests, build tag `chaos`
├── deploy/
│   ├── compose.yaml
│   ├── prometheus/
│   └── grafana/
├── scripts/                       gen-testvideo.sh, cut-segments.sh
└── docs/                          design doc, benchmark results
```

Choices baked in here:

- **The fleet is goroutines, not containers.** `agent --cameras 300` runs 300 independent camera loops in one process, each with its own queue directory and sequence file. Single-agent crash tests run separate `--cameras 1` processes.
- **Generated protobuf code is committed**, so cloning and building needs only Go.
- **Test video is a generated test pattern** (`ffmpeg -f lavfi -i testsrc` with its built-in seconds counter, plus light noise so it encodes at a realistic 1.5 Mbps), not a downloaded clip: no licensing questions, and the counter makes playback checks easy.

## The API contract (pinned in B1, used by every batch after)

`Upload` shipped in B1 as `ingest.v1.IngestService` (buf's lint rules want the `Service` suffix). `Heartbeat` and `GetMembers` are added in B6, when there is something behind them; adding RPCs is backward compatible.

```protobuf
service IngestService {
  rpc Upload(UploadRequest) returns (UploadResponse);
  rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);   // B6
  rpc GetMembers(GetMembersRequest) returns (GetMembersResponse); // B6
}

message UploadRequest {
  string tenant_id = 1;
  string camera_id = 2;
  uint64 seq = 3;
  google.protobuf.Timestamp start_time = 4;
  uint32 duration_ms = 5;
  bytes sha256 = 6;
  bytes data = 7;            // whole segment, max 8 MB
}
message UploadResponse {
  bool duplicate = 1;        // already stored with the same checksum
}
```

How the agent treats each result. This table is the retry policy, and the chaos tests check it:

| Gateway returns | Meaning | Agent does |
| --- | --- | --- |
| `OK` | Committed (new or duplicate) | Delete from queue, advance |
| `RESOURCE_EXHAUSTED` + `RetryInfo` | Overloaded or rate limited | Wait the hinted delay plus jitter, retry |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED` | Gateway or data tier down | Exponential backoff with full jitter, retry |
| `FAILED_PRECONDITION` + `ErrorInfo{reason: NOT_OWNER}` | Wrong gateway | Refresh members, recompute owner, retry now |
| `ALREADY_EXISTS` | Same (camera, seq), **different** checksum | Move to `quarantine/`, alert metric, continue. Never retry |
| `INVALID_ARGUMENT` | Bad request (bug) | Quarantine, alert, continue |

`RetryInfo` and `ErrorInfo` are the standard `google.rpc` error details, so no custom error format is needed.

---

## B0: Setup

**Depends on:** nothing · **Estimate:** 2 h

- [you] Install Go, ffmpeg, buf; start Docker Desktop with 12 GB+ memory
- [code] `go mod init`, Makefile skeleton, `.gitignore` (binaries, `receipts/`, `review-receipts/`, local data dirs)
- [code] `golangci-lint` config
- [code] GitHub Actions: `go vet`, `golangci-lint`, `go test ./...` on every push; integration tests (`-tags integration`, testcontainers) on pull requests
- [code] `scripts/gen-testvideo.sh`: a 60 s 720p test pattern with keyframes every 2 s, written to `testdata/` (gitignored; the script is the source of truth)

**Done when:** `make test` passes on an empty module and CI is green.

## B1: Walking skeleton

**Depends on:** B0 · **Estimate:** 8 h

- [code] `proto/ingest/v1/ingest.proto` and generated code (`make proto`)
- [code] `migrations/0001_segments.sql`; migration runner on gateway startup
- [code] `internal/objstore`: key layout `{tenant}/{camera}/{yyyy}/{mm}/{dd}/{hh}/{seq:010}-{sha256[:12]}.ts`, PUT with user-metadata (camera, seq, start_ts, duration, sha256)
- [code] `internal/gateway/ingest`: PUT → `INSERT ... ON CONFLICT DO NOTHING` → if nothing was inserted, compare checksums to decide between `OK{duplicate}` and `ALREADY_EXISTS`
- [code] `internal/agent/source`: `Source` interface (`Next(ctx) (Segment, error)`) and the synthetic implementation, which pre-cuts the test video once and replays segments on a 4 s ticker
- [code] Agent with no buffer yet: source → upload → log
- [code] `internal/metrics`: upload latency histogram, bytes, results by status code, on `/metrics` for both binaries
- [code] `deploy/compose.yaml`: SeaweedFS, Postgres, Prometheus, Grafana, one gateway, one agent
- [code] Integration test (testcontainers): upload, upload again (duplicate), upload a different checksum for the same key (`ALREADY_EXISTS`)

**Done when:** `make up && make fleet N=10` runs for 10 minutes, `make itest` passes, and a downloaded segment plays in a video player ([you] judge playback once).

**As built**, beyond the list above:

- The write path looks up `(camera, seq)` before writing, so a retry after a lost ack costs one indexed SELECT instead of re-uploading the segment. `PUT` then `INSERT ... ON CONFLICT` remains the safety net for racing uploads.
- The gateway proves the bucket accepts writes at startup (writes and deletes `.probe/ready`). SeaweedFS creates a bucket's volumes on its first write, which took up to 9 s; without the probe the first real upload pays that cost.
- Migrations take a Postgres advisory lock, so B6's three gateways can start at once.
- `gateway healthcheck` subcommand for compose, since the distroless image has no shell.
- `cmd/segctl` lists and downloads segments, verifying each download against the indexed SHA-256.
- B1 started each camera's sequence numbers from the clock in milliseconds; B2 replaced that with the persisted counter.

## B2: Durable edge and the verifier

**Depends on:** B1 · **Estimate:** 10 h. This is the most important batch: every later claim of "zero lost" rests on it.

- [code] `internal/agent/seqstore`: read `next_seq`; write `next_seq+1` to a temp file, fsync, rename, fsync directory, *before* the segment starts
- [code] `internal/agent/queue`: write to `tmp/`, fsync, rename into `queue/{seq:010}.ts` with a sidecar `.meta`; list in order; delete on ack; size cap with drop-oldest that records the dropped range
- [code] `internal/agent/ledger`: append `(camera, seq, sha256, status)` lines, fsynced; statuses `recorded`, `dropped_policy`, `quarantined`
- [code] `internal/agent/uploader`: the retry table above; full-jitter backoff with a cap; one uploader goroutine per camera
- [code] `cmd/verifier`: reads ledgers and compares them with Postgres rows and SeaweedFS objects. Reports `lost`, `duplicate_rows`, `orphan_objects`, `checksum_mismatch`, `policy_dropped`. Non-zero exit on any unexplained loss. JSON output for the chaos harness
- [code] Unit tests: queue order across restarts; seqstore never reuses a number under simulated crashes (kill between every step); backoff bounds
- [code] Crash test: start an agent, `kill -9` it at random points 50 times, restart each time, run the verifier

**Done when:** the 50-kill crash test passes the verifier with zero lost and zero reused sequence numbers.

**As built**, beyond the list above:

- Order of writes for each segment: reserve the seq (counter saved first), record, write it durably to the queue, write the `recorded` ledger line, and only then let the uploader see it. The queue's commit point is renaming the `.meta` into `queue/`, after the `.ts` rename is flushed, so a crash leaves a complete entry or nothing. The first version wrote the ledger line after publishing to the uploader. A `kill -9` in that gap could leave a stored segment the ledger never mentions, so the crash test now also requires `unledgered_rows` to be 0. `internal/durable` holds the shared write-to-temp, fsync, rename, fsync-directory helper.
- Startup repair: the camera adds a `recorded` line for any queued segment the ledger is missing (a crash between the two writes), quarantines damaged queue entries, and raises the counter above every seq in the queue and ledger. So even a lost or stale counter file cannot cause reuse. The crash test confirmed this: with counter saving disabled, the test still passed because of this step, and it failed (440 reused) only when both were disabled.
- Each camera's state directory is locked with `flock`, so two processes pointed at the same directory fail instead of sharing sequence numbers. The OS releases the lock on `kill -9`.
- The uploader verifies the queued bytes against their checksum before sending, and quarantines local corruption instead of uploading it.
- The verifier counts any second `recorded` line for a seq as reuse, even with identical bytes, since the synthetic library repeats segments. It also reports `pending` (still queued), `quarantined`, `missing_objects`, `unledgered_rows` and `skipped_seqs`. `-deep` downloads every object and checks its bytes. It reads ledgers, then queues, then the index, then storage, so a segment that moves forward mid-read is never counted as lost.
- `make crashtest` runs the crash test, which is also part of `make itest` and CI. It uses 100 ms segments and 3 cameras, so each run kills during recording, queue writes and uploads. Result with the final code, 50 kills in 68 s: 1051 stored, 0 lost, 0 reused, 0 pending, 0 unledgered, every object re-downloaded and verified. Deleting from the queue before the ack made it fail with 11 lost in 20 kills.
- Compose run with 10 cameras: stopping the gateway for 30 s queued 75 segments on disk. After the gateway restarted, the backlog drained in 27 s: 92 retries, 0 dropped. A `docker kill` (SIGKILL) of the agent then restarted cleanly, and `make verify ARGS=-deep` passed.
- Compose: the agent's state lives on the `agentstate` volume, owned by the image's non-root user. `make verify [ARGS=-deep]` runs the verifier in a one-off container against that volume. `make reset` deletes it along with everything else.
- Only the gateway service builds the image; the agent and verifier reuse it. Three services building one tag at once failed with "image already exists". The image is tagged `vip:local` rather than by git version, which went stale after each commit (`make verify` looked for an image that was never built) and left an image behind per commit. The binaries still report their version.
- Queue limit default: 1 GiB per camera, about 90 minutes of 1.5 Mbps video. Ledgers are never rotated yet; at about 200 bytes per segment that is about 4 MB per camera per day.

## B3: Real RTSP source

**Depends on:** B2 · **Estimate:** 4 h

- [code] MediaMTX and 3 ffmpeg publisher containers (`-stream_loop -1 -re -c copy`) in compose
- [code] `source/rtsp`: runs `ffmpeg -rtsp_transport tcp -i rtsp://... -c copy -f segment -segment_time 4 -segment_list list.csv ...` and treats a segment as closed only when it appears in the segment list. A file that is still in the output directory may be half-written, so watching the directory alone is not enough
- [code] Restart ffmpeg with backoff when the camera stream drops; log the gap
- [you] Watch a few segments from a real camera path and confirm they play and run about 4 s

**Done when:** 3 RTSP cameras and 10 synthetic cameras run together for 30 minutes and pass the verifier.

## B4: Chaos harness and fleet scale

**Depends on:** B2 · **Estimate:** 7 h

- [code] `chaos/` package behind the `chaos` build tag: each scenario is a Go test that runs `docker compose`, injects a fault, waits, runs the verifier, and writes a result JSON to `docs/results/`
- [code] Toxiproxy between agents and gateway; helper to cut and restore the link through its HTTP API
- [code] Packet loss: a `nicolaka/netshoot` sidecar with `cap_add: NET_ADMIN` and `network_mode: service:agent` that runs `tc qdisc add dev eth0 root netem loss 10% delay 500ms`. A sidecar avoids depending on Pumba's arm64 support
- [code] Scenarios: link cut 1, 5, and 15 minutes; 10% loss plus 500 ms; disk full (small tmpfs buffer plus a long cut)
- [code] Catch-up time metric: time from link restore until the queue depth returns to its steady state
- [code] Fleet: run 100, then 300 cameras; confirm the agent process itself isn't the bottleneck (CPU profile with `pprof`)

**Done when:** `make chaos SCENARIO=network` passes all network scenarios at 100 cameras.

## B5: Backpressure and data-tier outages

**Depends on:** B4 · **Estimate:** 7 h

- [code] `internal/gateway/admission`: a semaphore on in-flight uploads; when full, `RESOURCE_EXHAUSTED` with a `RetryInfo` delay that grows with how full it is
- [code] Per-camera `rate.Limiter` (`golang.org/x/time/rate`); per-tenant limiter at `tenant_limit / live_nodes` (live nodes is 1 until B6)
- [code] Gateway health: if the Postgres or SeaweedFS call fails, return `UNAVAILABLE`, never `OK`
- [code] Scenarios: burst (every camera releases a 5-minute backlog at once), Postgres stopped 2 minutes, SeaweedFS stopped 2 minutes, one noisy tenant at 10x its rate
- [code] First benchmark script: ramp synthetic cameras until p99 upload latency exceeds 1 s; record the knee

**Done when:** all four scenarios pass the verifier, and the noisy-tenant scenario shows the other tenants' p99 unchanged.

## B6: Membership and routing

**Depends on:** B5 · **Estimate:** 9 h

- [code] etcd in compose; `internal/membership`: register under `/gateways/{id}` with a 5 s lease and keepalive; watch the prefix; expose the current member list
- [code] Rendezvous hashing: `owner(camera) = argmax over members of hash(member, camera)`. Property tests: balanced within 10% at 3 nodes, and removing a node moves only that node's cameras
- [code] `GetMembers` RPC; `NOT_OWNER` responses carry the member list; agent caches members and refreshes on `NOT_OWNER` or connection failure
- [code] `internal/gateway/ownership`: owner tracks per-camera last heartbeat and highest contiguous `seq`; metrics for offline cameras and gaps
- [code] Gateway steps down (stops claiming ownership) the moment its lease is lost, before it re-registers
- [code] Compose with 3 gateways, each behind its own Toxiproxy listener

**Done when:** 300 cameras spread across 3 gateways within 10% of even, and a scripted graceful shutdown of one gateway moves its cameras with zero loss.

## B7: Failpoints, reconciler, and failover

**Depends on:** B6 · **Estimate:** 8 h

- [code] `internal/failpoint`: `failpoint.Inject("after_put")` that panics or exits when `FAILPOINT=after_put` matches. Compiled out unless built with the `failpoint` tag, so it never ships in a normal build
- [code] `internal/gateway/reconciler`: every 60 s, list objects in the last 2 hours' prefixes that are older than 10 minutes and have no row; insert the row from object metadata (adopt). Delete only checksum conflicts. Each gateway reconciles only the cameras it owns, so no lock is needed
- [code] Scenarios: crash at `after_put`; `docker kill` a gateway under load; `docker pause` a gateway for 30 s (lease expires), then unpause
- [code] Failover time measurement: kill timestamp to the first successful upload from a moved camera

**Done when:** all three scenarios pass the verifier; the orphan is adopted within one sweep; failover time is recorded.

## B8: Outbox and NATS (optional)

**Depends on:** B2 (can be done any time after) · **Estimate:** 5 h

- [code] `migrations/0002_outbox.sql`; the ingest transaction inserts the outbox row together with the segment row
- [code] `internal/gateway/outbox`: relay loop with `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 100`, publish with `Nats-Msg-Id: {camera}:{seq}`, mark published; metric for outbox lag
- [code] NATS JetStream in compose; stream `SEGMENTS` with a 10-minute dedup window
- [code] Scenario: stop NATS for 2 minutes. Ingest p99 must stay unchanged; the outbox must drain afterward

**Done when:** the NATS-outage scenario passes, and every row eventually has a published event.

## B9: Detection worker and query API (optional)

**Depends on:** B8 · **Estimate:** 6 h

- [code] `worker/`: Python 3.12 container, NATS pull consumer (`AckWait` 30 s, `MaxDeliver` 5, dead-letter subject), fetch segment from SeaweedFS, decode one frame with PyAV, run YOLOv8n ONNX, insert detections `ON CONFLICT DO NOTHING`
- [code] `migrations/0003_detections.sql`
- [code] Query endpoint on the gateway: `GET /v1/segments?camera=12&label=person&since=1h`
- [code] Scenarios: kill a worker mid-inference (redelivered, no duplicate detections); run 2 workers and confirm both take work
- [you] Look at a few detections and confirm the labels match the frame. The test pattern has no people, so add a short clip with people for this check (any royalty-free stock clip)

**Done when:** detection lag at 100 cameras is measured, and the worker-kill scenario leaves no segment without detections.

## B10: Benchmarks and packaging

**Depends on:** B7, and B9 if built · **Estimate:** 9 h

- [code] Grafana dashboard JSON: upload p50/p99, throughput, queue depth per site, rejections by reason, owner distribution, outbox lag, detection lag
- [code] `make demo`: brings up the full stack, starts 100 cameras, opens Grafana
- [code] `make bench`: runs the four published benchmarks and writes `docs/results/benchmarks.md` with hardware specs
- [code] README (quick start, architecture, results table) and `docs/design.md` built from PLAN.md's decisions table
- [you] Run `make bench` on a quiet machine (close other apps, plug in power) and check the numbers make sense
- [you] Record the 2-minute demo video
- [you] Fill the resume bullets with the measured numbers

**Done when:** a fresh clone on another machine runs `make demo` successfully, and every [X] in PLAN.md's resume bullets has a measured value.

---

## Out of scope for these batches

Listed in PLAN.md as stretch goals or scope cuts; not planned here:

- Fleet control plane and OTA updates
- Live-first upload lane
- Multi-node SeaweedFS and a Postgres replica
- Semantic search
- Kubernetes deployment
- Raspberry Pi demo (it needs hardware; the RTSP source from B3 would work on it unchanged)
- Authentication beyond a static per-tenant API key, and live HLS viewing

## Risks to watch

| Risk | Where it bites | Mitigation |
| --- | --- | --- |
| Docker Desktop memory runs out at 300 cameras with 3 gateways | B4 to B7 | Set 12 GB+; the synthetic fleet runs as one process; drop to 200 cameras if needed and say so |
| macOS `fsync` is slow (Go uses `F_FULLFSYNC` on darwin) | B2 tests on the host | Run fleet agents in Linux containers; host tests use small counts |
| Chaos tests are flaky because of timing | B4 onward | Assert on the verifier's final counts after queues drain, never on intermediate timing; retry setup, never assertions |
| Benchmarks reflect the laptop, not the design | B5, B10 | Publish hardware specs with every number; report where the bottleneck was (gateway CPU, SeaweedFS disk, Postgres) |
| Scope creep in B6 (membership edge cases) | Weeks 5 to 6 | The fallback in PLAN.md: static members from config, keeping rendezvous hashing and `NOT_OWNER` |
