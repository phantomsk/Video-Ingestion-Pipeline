# Video Ingestion Pipeline: Build Plan

Dec 1, 2026 · Sriraam · Revision 2

## Goal

Build a Go system that ingests video from a simulated fleet of 100+ cameras, survives network drops and node crashes without losing or duplicating footage, and proves it with published chaos tests and benchmarks. Target: a working demo, a design doc, and resume bullets with real numbers in about 8 weeks at 8 to 10 hours a week (64 to 80 hours total).

What it shows a recruiter at Verkada or a physical AI company:

- You understand edge devices on unreliable networks, which is their core problem
- You can reason about partial failure, idempotency, backpressure, and partitioning in real code
- You measure systems instead of describing them
- You can connect an ML model to a production pipeline, which fits your ML-adjacent backend focus

## The core guarantee

Every design choice below serves one sentence:

> **Every segment a camera records is stored exactly once in SeaweedFS and indexed exactly once in Postgres, even when networks drop, nodes crash, or processes pause.**

The mechanism is **at-least-once delivery plus idempotent writes**, which together give effectively-once results. Say it that way in interviews; claiming "exactly-once delivery" invites a well-deserved pushback.

- The agent deletes a segment from its disk buffer **only after** the gateway acks it.
- The gateway acks **only after** the Postgres transaction commits.
- Every write on the path (object PUT, row INSERT, event publish, detection INSERT) is safe to repeat.

A useful consequence: **correctness never depends on membership or sharding being right.** If two gateways briefly both think they own a camera, the unique constraint absorbs it. Sharding is a performance and bookkeeping choice, not a safety mechanism. That one idea answers most "what about split brain?" questions.

## Architecture

```mermaid
flowchart LR
    subgraph onsite["On site"]
        cam["Camera source<br/>real: ffmpeg → MediaMTX (RTSP)<br/>synthetic: pre-cut segments"]
        agent["Edge agent (Go)<br/>4 s MPEG-TS segments<br/>durable disk queue, retries"]
    end
    subgraph cloud["Cloud"]
        gw["Gateway x3 (Go)<br/>rendezvous-hashed owners<br/>idempotent writes"]
        etcd["etcd<br/>membership leases"]
        s3["SeaweedFS (S3 API)<br/>video segments"]
        pg["PostgreSQL<br/>segments, outbox,<br/>detections"]
        relay["Outbox relay<br/>(in each gateway)"]
        nats["NATS JetStream<br/>segment-stored events"]
        worker["Detection workers<br/>Python + YOLO (ONNX)<br/>competing consumers"]
    end
    cam --> agent
    agent -- "gRPC Upload (unary)" --> gw
    gw <-- "lease + watch" --> etcd
    gw -- "1. PUT object" --> s3
    gw -- "2. INSERT segment + outbox row (one txn)" --> pg
    pg --> relay
    relay -- "publish, Msg-Id = camera:seq" --> nats
    nats --> worker
    worker -- "INSERT detections (idempotent)" --> pg
```

Write path for one segment:

1. Agent closes a segment file, fsyncs it, and atomically renames it into the upload queue.
2. Agent calls `Upload(camera_id, seq, start_ts, sha256, bytes)` on the camera's owning gateway.
3. Gateway PUTs the object to a deterministic key (see below). A retry overwrites the same bytes, which is harmless.
4. Gateway runs one Postgres transaction: `INSERT segment ... ON CONFLICT DO NOTHING` plus an `INSERT outbox` row.
5. Gateway acks. Agent deletes its local copy.
6. Later, an outbox relay publishes the event to NATS. Ingestion never waits on NATS.

## Design decisions and tradeoffs

These are the changes from revision 1 and the reasoning behind each. They also make the backbone of the design doc.

| # | Decision | Revision 1 | Why it changed |
| --- | --- | --- | --- |
| 1 | Two camera sources behind one Go interface: a real RTSP path for a few cameras and a synthetic source for the fleet | 100+ ffmpeg cameras plus 100+ ffmpeg segmenters | 200+ ffmpeg processes on one laptop measure your laptop's CPU, not your system. The synthetic source replays pre-cut segments at real time, so every byte still goes through the same buffer, upload, and gateway code. You can scale to 500+ cameras and find the real limit. |
| 2 | Unary `Upload` RPC per whole segment; no chunked, resumable uploads | Chunked, resumable client-streaming uploads | A 4 s segment at 1 to 2 Mbps is about 0.5 to 1 MB. Resuming saves almost nothing, and partial-upload state on a gateway breaks failover. Each unary call gets its own deadline and status code, which makes backpressure and retries simple. Set gRPC max message size to 8 MB. |
| 3 | Sequence numbers persisted on disk; gaps allowed, reuse never | (camera ID, sequence number) with no rule for restarts | If an agent restarts and its counter resets to 0, new footage collides with old keys, gets treated as a duplicate, and is **silently dropped**. That is the worst possible failure for this project. Persist `next_seq` with fsync *before* starting each segment. A crash can skip a number (a visible gap) but can never reuse one. |
| 4 | SHA-256 per segment, stored in the row and in the object key | Not specified | It tells a true retry apart from a key collision. Same key with a different checksum means a bug, so log it, alert on it, and never overwrite. |
| 5 | Deterministic, content-addressed object key: `{tenant}/{camera}/{yyyy}/{mm}/{dd}/{hh}/{seq:010}-{sha256[:12]}.ts` | Object key not specified | Retries write the same key, so there are no orphan copies. Time-based prefixes let the reconciler scan only recent hours instead of listing the whole bucket. |
| 6 | Reconciler **adopts** orphans instead of deleting them, after a grace period | Reconciler "cleans up" orphans | An object without a row is complete, checksummed footage, usually from a gateway that crashed between PUT and INSERT. Store the metadata as object user-metadata so the reconciler can insert the missing row. Only act on objects older than 10 minutes, or it races with in-flight uploads. Delete only checksum conflicts. |
| 7 | Transactional outbox for NATS events | Gateway publishes to NATS directly | A direct publish is a dual write: the row commits, the publish fails, and detection never runs. Publishing before the ack instead would make ingestion go down whenever NATS does. The outbox keeps ingestion dependent only on SeaweedFS and Postgres. Relays in every gateway claim rows with `FOR UPDATE SKIP LOCKED`, so no leader election is needed. JetStream `Nats-Msg-Id` dedup plus idempotent detection inserts make republishing safe. |
| 8 | Membership via etcd leases (TTL about 5 s) and watches | "Heartbeats (or etcd)" | Hand-rolled heartbeat membership is a project of its own, and getting it wrong hides real bugs. etcd leases are the standard tool (Kubernetes uses them). Failover time is roughly lease TTL plus the agent's refresh delay, which you can tune and measure. |
| 9 | Rendezvous (HRW) hashing instead of a consistent-hash ring | Consistent hashing | With 3 nodes, a ring without virtual nodes balances badly. HRW is about 15 lines, balances well at small N, and moves only the dead node's cameras when membership changes. Mention the ring and when it wins (large N, needs O(log N) lookup) in the design doc. |
| 10 | Owner routing: the agent computes the owner from a member list; a non-owner replies `NOT_OWNER` with the current list | Not specified | Agents are at the edge and should never talk to etcd. Any gateway can return membership. During churn the agent may bounce once or twice, which backoff bounds, and correctness is unaffected (see "core guarantee"). |
| 11 | Justify sharding honestly | Sharding presented as required | Writes alone don't need sharding; an L4 load balancer would work. Sharding gives each camera **one owner** for liveness tracking, gap detection, and an accurate per-camera rate limit without cross-node coordination. Put this in the design doc so an interviewer doesn't have to ask. |
| 12 | Per-tenant limits are approximate: each node enforces `tenant_limit / live_nodes` | Per-tenant token bucket | Tenants span cameras, and cameras span nodes, so a per-node bucket would give a tenant 3x its limit. Dividing by live node count is simple and close enough. Name the exact alternative (a central limiter or Redis) and its cost. |
| 13 | Backpressure = concurrency limit plus `RESOURCE_EXHAUSTED` with a retry-after hint | "Bounded queues" | With unary RPCs, the "queue" is a semaphore on in-flight uploads. Rejected work stays on the agent's disk, which is the right place: the edge buffer exists to absorb exactly this. |
| 14 | Packet loss via `tc netem` (Pumba or `cap_add: NET_ADMIN`); Toxiproxy for latency, bandwidth, and full cuts | Toxiproxy for 10% packet loss | Toxiproxy works at the TCP level and cannot drop packets. netem can, and it works inside Docker Desktop's Linux VM. |
| 15 | MPEG-TS segments with `-c copy`, keyframe every 2 s on the source | 4 s segments, codec unspecified | ffmpeg can only cut on keyframes. Without a fixed GOP, "4 s" segments come out 3 to 8 s long. `-c copy` avoids re-encoding (near-zero CPU), and `.ts` files play on their own without an init segment. |
| 16 | Measure from week 2, not week 8 | Benchmarks and dashboards in the last week | Every phase's "done when" needs numbers. Prometheus metrics and the verifier come first so later phases are measured as you build them. |
| 17 | Add stateful-tier and pause chaos tests | Only network and gateway failures | Postgres and SeaweedFS are single nodes; an interviewer will notice. Show the system degrading correctly: gateways stop acking, agents buffer, nothing is lost. `docker pause` simulates a GC pause or zombie node whose lease expired. |
| 18 | SeaweedFS for object storage, accessed through `aws-sdk-go-v2` | MinIO with `minio-go` | The MinIO server repository was archived in 2026, its last release was October 2025, and its Docker Hub image is gone. SeaweedFS is maintained, Apache-2.0, and written in Go, and its S3 API covers everything this project needs (PUT with user metadata, HEAD, GET, ListObjectsV2 by prefix). Using the AWS SDK instead of a store-specific client means the gateway talks plain S3, so switching to AWS S3 is a config change. |

## Tech stack

Everything is free and runs on one laptop with Docker Compose.

| Layer | Choice | Why |
| --- | --- | --- |
| Language | Go | Goroutines and channels fit concurrent record, buffer, and upload loops; one static binary per service |
| Camera (real) | ffmpeg `-stream_loop -1 -re -c copy` into MediaMTX, about 3 to 10 cameras | Behaves like a real IP camera; proves the RTSP path works |
| Camera (fleet) | Synthetic source in the agent: replays pre-cut `.ts` segments every 4 s | Scales to 500+ cameras on a laptop without measuring ffmpeg |
| Edge to gateway | gRPC, unary `Upload` per segment, plus `Heartbeat` and `GetMembers` | Per-call deadlines and status codes; simple retry semantics |
| Object storage | SeaweedFS (S3 gateway), accessed with `aws-sdk-go-v2` | Maintained, Apache-2.0, written in Go; the gateway uses the real AWS S3 client, so the code ports to AWS unchanged |
| Metadata | PostgreSQL (`pgx`) | Unique constraints enforce dedup; also hosts the outbox |
| Membership | etcd (`clientv3`) | Leases and watches for gateway liveness |
| Event bus | NATS JetStream | Durable stream, per-message dedup, pull consumers for competing workers |
| Detection | Python worker, YOLOv8n via ONNX Runtime, one sampled frame per segment | A real model at the end; Python avoids cgo pain in Go |
| Observability | Prometheus and Grafana | Upload latency histograms, buffer depth, rejections, outbox lag, consumer lag |
| Chaos | Toxiproxy, Pumba / `tc netem`, `docker kill` / `pause`, Go failpoints | Network faults, packet loss, crashes, and crashes at exact code points |
| Tests | Go unit tests plus `testcontainers-go` integration tests | Real Postgres, SeaweedFS, and etcd in tests, not mocks |

### Schema sketch

```sql
CREATE TABLE segments (
  camera_id   TEXT        NOT NULL,
  seq         BIGINT      NOT NULL,
  tenant_id   TEXT        NOT NULL,
  start_ts    TIMESTAMPTZ NOT NULL,  -- camera clock; display only
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),  -- gateway clock; latency math
  duration_ms INT         NOT NULL,
  sha256      BYTEA       NOT NULL,
  object_key  TEXT        NOT NULL,
  PRIMARY KEY (camera_id, seq)
);

CREATE TABLE outbox (
  id           BIGSERIAL PRIMARY KEY,
  camera_id    TEXT   NOT NULL,
  seq          BIGINT NOT NULL,
  published_at TIMESTAMPTZ  -- NULL until the relay publishes it
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE detections (
  camera_id     TEXT   NOT NULL,
  seq           BIGINT NOT NULL,
  model_version TEXT   NOT NULL,
  label         TEXT   NOT NULL,
  confidence    REAL   NOT NULL,
  bbox          REAL[] NOT NULL,
  PRIMARY KEY (camera_id, seq, model_version, label, bbox)
);
```

Order by `seq`, never by camera timestamps: camera clocks drift.

## Build plan

Eight weeks, each phase ending in something that runs and is measured. Phases 1 to 4 are the core; 5 and 6 make it stand out.

1. **Week 1: walking skeleton**
    - Docker Compose with SeaweedFS, Postgres, Prometheus, Grafana
    - Protobuf definitions; gateway with unary `Upload` → SeaweedFS PUT → Postgres insert
    - Agent with the `Source` interface and the synthetic source; uploads directly, no buffer yet
    - Prometheus metrics on both sides from day one (upload latency histogram, bytes, errors)
    - Done when: 10 synthetic cameras upload for 10 minutes and you can list and play back a segment
2. **Week 2: durable edge and idempotency**
    - Disk queue: write to `tmp/`, fsync, rename into `queue/{seq:010}.ts`, fsync the directory. The filesystem is the queue; no embedded database needed
    - Persisted `next_seq` (decision 3), SHA-256, deterministic object keys, `ON CONFLICT DO NOTHING`
    - Uploader goroutine: FIFO drain, exponential backoff with full jitter, delete only on ack
    - Agent appends every recorded `(camera, seq, sha256)` to a durable local log for the verifier
    - **Verifier**: compares each agent's log with Postgres and SeaweedFS; reports lost, duplicate, and conflicting segments. Everything after this week is judged by it
    - Real RTSP source: MediaMTX plus 3 ffmpeg cameras, segmented with `-f segment -segment_time 4 -c copy`
    - Done when: `kill -9` on an agent mid-upload, then restart, gives zero lost, zero duplicates, and no reused sequence numbers
3. **Week 3: bad networks and a fleet**
    - Toxiproxy between agents and gateway (one proxy per site simulates a site's uplink dropping)
    - netem for packet loss
    - Scale the synthetic fleet to 100, then 300+ cameras
    - Disk-full policy: when the buffer passes its cap, drop the oldest segments, count them in a metric, and write the dropped range to the local log so the verifier reports it as policy loss, not a bug
    - Done when: a 5-minute cut loses zero segments, and you have a measured catch-up time
4. **Week 4: backpressure and a stateful-tier outage**
    - Gateway concurrency limit, `RESOURCE_EXHAUSTED` with retry-after; agents honor it
    - Per-camera token bucket plus the approximate per-tenant limit (decision 12)
    - Chaos: stop Postgres, then SeaweedFS, for 2 minutes each. Gateways must return `UNAVAILABLE` and never ack
    - First benchmark pass: streams per gateway before p99 upload latency exceeds 1 s
    - Done when: an all-cameras burst causes no crash, buffers drain afterward, and a Postgres outage loses nothing
5. **Weeks 5 to 6: three gateways, leases, and failover**
    - Gateways register in etcd with a 5 s lease and watch the member prefix
    - Rendezvous hashing; `GetMembers` RPC; `NOT_OWNER` redirect (decision 10)
    - Owner tracks per-camera liveness (heartbeats) and gaps in `seq`
    - Failpoints (an env-var hook such as `FAILPOINT=after_put`) to crash the gateway between PUT and INSERT
    - Reconciler that adopts orphans after a grace period (decision 6); runs in every gateway over a hash-partitioned prefix range, or under a short etcd lock
    - Chaos: `docker kill` a gateway mid-upload; `docker pause` one for 30 s so its lease expires, then unpause it
    - Done when: killing a gateway moves its cameras within the measured failover time with zero loss, and a crash at the failpoint is repaired in one reconciler sweep
6. **Week 7: outbox, events, and a real model**
    - Outbox rows in the ingest transaction; relay with `FOR UPDATE SKIP LOCKED` (decision 7)
    - JetStream stream with dedup window; pull consumer shared by 2 or more Python workers; `AckWait`, `MaxDeliver`, and a dead-letter subject for segments that keep failing
    - Worker decodes one frame per segment, runs YOLOv8n, inserts detections idempotently
    - Query API: "segments with a person on camera 12 in the last hour"
    - Chaos: kill NATS for 2 minutes (ingest must be unaffected; the outbox backlog then drains); kill a worker mid-inference (the message is redelivered)
    - Done when: detection lag is measured and every stored segment eventually has detections
7. **Week 8: prove it and package it**
    - Full chaos suite and benchmarks on a clean run; record hardware specs next to every number
    - Grafana dashboard, a 2-minute demo video, README, and a design doc built from the decisions table
    - Done when: someone can clone the repo, run `make demo`, and watch it work

## Failure testing and benchmarks

Every scenario checks the same invariant with the verifier: zero lost (except policy drops the agent reported), zero duplicates, zero checksum conflicts.

| Scenario | How to inject it | Pass condition and what to record |
| --- | --- | --- |
| Site loses network | Toxiproxy cuts the link for 1, 5, and 15 minutes | Zero lost; catch-up time |
| Flaky network | netem 10% loss plus 500 ms latency | Uploads complete; p99 upload latency |
| Agent crash | `kill -9` the agent mid-upload and mid-segment | No reused `seq`; zero lost from the queue |
| Gateway crash | `docker kill` one of 3 gateways under load | Cameras move to new owners; failover time |
| Zombie gateway | `docker pause` a gateway past its lease, then unpause | Lease lost, it stops acting as owner; zero duplicates |
| Crash between PUT and INSERT | Failpoint `after_put` | Orphan adopted within one reconciler sweep |
| Postgres or SeaweedFS outage | `docker stop` for 2 minutes | No false acks; agents buffer; zero lost after recovery |
| NATS outage | `docker stop` NATS for 2 minutes | Ingest latency unchanged; outbox drains after recovery |
| Burst load | Every camera uploads its backlog at once | No crash; rejections retried; buffers drain |
| Edge disk fills | Small buffer volume plus a long cut | Oldest dropped by policy, counted, and reported |

Benchmarks to publish (fill in once measured, with hardware listed):

- Max sustained camera streams per gateway node before p99 upload latency exceeds 1 s
- p50 and p99 time from segment closed on the agent to row committed
- Gateway failover time (kill to first successful upload from a moved camera)
- Detection lag from row committed to detections stored, at 100 cameras

The synthetic fleet produces segments on a fixed timer whether or not uploads keep up (an open-loop load generator), so latency numbers don't hide queueing delay.

## Target resume bullets

Templates only: every [X] must be replaced with a number you actually measured before it goes on the resume.

- Built a distributed video ingestion pipeline in Go with gRPC, SeaweedFS, and PostgreSQL, sustaining [X] concurrent camera streams across 3 gateway nodes at [X] ms p99 upload latency
- Designed durable edge buffering with idempotent, checksum-verified uploads, achieving zero lost or duplicated segments across [X] chaos scenarios including network partitions, packet loss, node crashes, and database outages
- Implemented lease-based gateway membership on etcd with rendezvous-hash camera ownership, reassigning cameras within [X] seconds of a node failure
- Decoupled ML inference from ingestion with a transactional outbox and NATS JetStream, making footage searchable by detected object within [X] seconds of capture

## Stretch goals and scope cuts

If time runs short, cut from the bottom: phase 6 (outbox, NATS, detection) is optional. Weeks 2 to 6 and the chaos suite are what make this a distributed systems project, so keep those.

Stretch goals, in order of recruiting value:

- Device fleet control plane: remote config and staged OTA updates for the agents
- Live-first upload lane: after an outage, upload the newest segment first and drain the backlog at a capped rate; measure the tradeoff against FIFO
- SeaweedFS with separate master, filer, and 3 volume servers (replication `001`) plus a Postgres replica, then rerun the stateful-tier chaos tests
- Semantic search: embed detection crops and query footage in plain English
- Run the edge agent on a Raspberry Pi with a USB webcam for a physical demo

Scope cuts that are fine to make:

- Skip authentication beyond a static API key per tenant
- Skip live viewing and HLS playback; recorded segments are enough
- Use static gateway membership from a config file if etcd slips (keep rendezvous hashing and the `NOT_OWNER` redirect, so failover becomes manual instead of disappearing)
- Drop per-tenant limits and keep only per-camera limits and the gateway concurrency cap
