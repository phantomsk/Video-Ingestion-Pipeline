# Video Ingestion Pipeline: Build Plan

Dec 1, 2026 · Sriraam

## Goal

Build a Go system that ingests video from a simulated fleet of 100+ cameras, survives network drops and node crashes without losing or duplicating footage, and proves it with published chaos tests and benchmarks. Target: a working demo, a design doc, and resume bullets with real numbers in about 8 weeks at 8 to 10 hours a week.

What it shows a recruiter at Verkada or a physical AI company:

- You understand edge devices on unreliable networks, which is their core problem
- You can reason about partial failure, idempotency, backpressure, and partitioning in real code
- You measure systems instead of describing them
- You can connect an ML model to a production pipeline, which fits your ML-adjacent backend focus

## Architecture

```mermaid
flowchart LR
    subgraph onsite["On site"]
        cam["Fake camera<br/>ffmpeg loops a video<br/>into MediaMTX (RTSP)"]
        agent["Edge agent (Go)<br/>cuts 4 s segments<br/>disk buffer, retries"]
    end
    subgraph cloud["Cloud"]
        gw["Gateway x3 (Go)<br/>hash-sharded cameras<br/>idempotent writes"]
        minio["MinIO<br/>video segments<br/>(S3-compatible)"]
        pg["PostgreSQL<br/>segment index and<br/>detections"]
        nats["NATS JetStream<br/>segment-stored events"]
        worker["Detection worker<br/>Python, YOLO model<br/>runs on new segments"]
    end
    cam -- RTSP --> agent
    agent -- gRPC --> gw
    gw --> minio
    gw --> pg
    gw --> nats
    nats --> worker
    worker --> pg
```

The agent records to disk first and uploads in the background, so the network can fail without losing footage. The gateway writes video to MinIO before its index row in Postgres, and a reconciler cleans up any object left without a row.

## Tech stack

Everything is free and runs on one laptop with Docker Compose, so you can demo it anywhere.

| Layer | Choice | Why |
| --- | --- | --- |
| Language | Go | Goroutines and channels fit concurrent record, buffer, and upload loops; one static binary per service |
| Fake cameras | ffmpeg looping a video file into MediaMTX (RTSP server) | Behaves like a real IP camera without hardware |
| Edge to gateway | gRPC with client streaming | Typed contracts, built-in deadlines, efficient for chunked uploads |
| Object storage | MinIO | S3-compatible, so the code ports to AWS unchanged |
| Metadata | PostgreSQL | Segment index, cameras, tenants; unique constraints enforce deduplication |
| Event bus | NATS JetStream | Lightweight, durable streams for motion and detection events |
| Detection | Python worker running YOLO via ONNX Runtime | Puts a real model at the end of the pipeline |
| Observability | Prometheus and Grafana | Throughput, latency, and buffer-depth dashboards for the demo |
| Chaos | Toxiproxy plus docker kill / pause | Injects latency, packet loss, and partitions on demand |
| Load | A Go fleet simulator that spawns N camera agents | Lets you scale to 100+ streams from one script |

## Build plan

Eight weeks, each phase ending in something that runs. Phases 1 to 4 are the core; 5 and 6 are what make it stand out.

1. **Weeks 1 to 2: one camera, end to end (happy path)**
    - Docker Compose with MediaMTX, one ffmpeg fake camera, MinIO, and Postgres
    - Edge agent: pull RTSP, cut 4-second segments with ffmpeg, upload each over gRPC to a single gateway
    - Gateway: write segment to MinIO, then insert a metadata row (camera, sequence number, timestamps, object key)
    - Done when: you can list a camera's segments and play one back
2. **Week 3: survive a bad network**
    - Agent writes segments to a local disk buffer first; a separate uploader goroutine drains it
    - Chunked, resumable uploads with retries and exponential backoff plus jitter
    - Idempotency: key each segment by (camera ID, sequence number); a unique constraint makes retries harmless
    - Heartbeats so the gateway knows which cameras are online
    - Done when: cutting the network for 5 minutes loses zero segments and creates zero duplicates
3. **Week 4: a fleet and backpressure**
    - Fleet simulator that launches 100+ agents from one video file
    - Bounded queues in the gateway; reject with a retry-after signal when full instead of falling over
    - Per-tenant rate limits (token bucket) so one noisy tenant cannot starve others
    - Done when: a burst from every camera at once degrades gracefully and the buffers drain afterward
4. **Weeks 5 to 6: scale out the gateway**
    - Run 3 gateway nodes; assign cameras with consistent hashing on camera ID
    - Membership through heartbeats (or etcd) so cameras rehash when a node dies or joins
    - Fix the crash window between the object write and the metadata write: write the object first, then the row, plus a reconciler that finds orphaned objects
    - Done when: killing a gateway mid-upload moves its cameras to other nodes with no lost footage
5. **Week 7: events and a real model**
    - Gateway publishes a segment-stored event to NATS JetStream
    - Python worker samples frames, runs YOLO, and writes detections (person, vehicle) back to Postgres
    - Simple query API: show segments with a person on camera 12 in the last hour
    - Done when: detections appear within a few seconds of upload and survive a worker restart
6. **Week 8: prove it and package it**
    - Run the chaos suite and benchmarks below; record the numbers
    - Grafana dashboard, a 2-minute demo video, and a README with a design doc covering your tradeoffs
    - Done when: someone can clone the repo, run one command, and watch it work

## Failure testing and benchmarks

Every test checks the same invariant: each segment a camera recorded exists exactly once in storage and the index. A verifier script compares each agent's local log of sequence numbers against Postgres and MinIO.

| Scenario | How to inject it | Pass condition |
| --- | --- | --- |
| Camera loses network | Toxiproxy cuts the link for 1, 5, and 15 minutes | Zero lost, zero duplicates; record catch-up time |
| Flaky network | 10% packet loss and 500 ms latency | Uploads complete; record p99 latency |
| Gateway crash mid-upload | docker kill on one of 3 gateways | Cameras rehash; zero lost; record failover time |
| Crash between object and metadata write | Kill the gateway at that exact point with a test hook | Reconciler repairs it within one sweep |
| Burst load | All cameras send at once | No crash; rejections are retried; buffers drain |
| Edge disk fills | Shrink the agent's buffer volume | Agent drops oldest segments by policy and reports it |

Benchmarks to publish (fill in once measured):

- Max sustained camera streams per gateway node before p99 upload latency exceeds 1 second
- p50 and p99 time from segment recorded to segment queryable
- Recovery time after a gateway node failure
- Detection lag from upload to stored result

## Target resume bullets

Templates only: every [X] must be replaced with a number you actually measured before it goes on the resume.

- Built a distributed video ingestion pipeline in Go with gRPC streaming, MinIO, and PostgreSQL, sustaining [X] concurrent camera streams across 3 gateway nodes at [X] ms p99 upload latency
- Designed resumable, idempotent uploads with on-device buffering, achieving zero lost or duplicated segments across [X] chaos tests covering network partitions, packet loss, and node crashes
- Implemented consistent-hash camera sharding with heartbeat-based failover, reassigning cameras within [X] seconds of a gateway failure
- Integrated an event-driven YOLO detection stage over NATS JetStream, making footage searchable by object within [X] seconds of capture

## Stretch goals and scope cuts

If time runs short, cut from the bottom of the plan: phase 5 is optional, but phases 2, 4, and the chaos suite are what make this a distributed systems project, so keep those.

Stretch goals, in order of recruiting value:

- Device fleet control plane: remote config and staged OTA updates for the agents (project 2 from the earlier list)
- Semantic search: embed detection crops and query footage in plain English
- Deploy the gateway to a small Kubernetes cluster on GCP or AWS free credits
- Run the edge agent on a Raspberry Pi with a USB webcam for a physical demo

Scope cuts that are fine to make:

- Skip authentication beyond a static API key per tenant
- Skip live viewing and HLS playback; recorded segments are enough
- Use static gateway membership instead of etcd if heartbeat-based membership slips
