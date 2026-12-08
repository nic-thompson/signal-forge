# Status snapshot — 2026-12-08 — Phase 8: replay event source and shared builder

> Snapshot of Phase 8 part-way through. The live consumer, the replay event source and the shared pipeline builder have landed; the cloud determinism test and the deployment write-up have not. Read `docs/phases/phase-8-plan.md` for the plan this reports against.

## Where we are

Phase 8 is in progress. Delivered, with the pull requests that carry them:

- **Live consumer** — `aws-event-pipeline-infra`, `scripts/consume_telemetry.py` (#13). Polls the ingestion queue and feeds `process_batch`; run locally.
- **Replay event source** — `aws-event-pipeline-infra`, `scripts/replay_event_source.py` (#15). Starts the existing replay workflow for a window, waits for it, drains the dedicated replay queue and returns a bounded list. It keeps only messages carrying its own `replay-name`, deduplicates on `event_id` and orders by `(event_timestamp, event_id)`. Injected into the replay CLI through `build_event_source=`; the stub in this package stays by design.
- **Shared pipeline builder** — `stream_pipeline.production.build_production_pipeline` (`signal-forge` #4); the consumer imports it (infra #16). A test in each repository pins the replay CLI and the consumer to it.
- **Documentation corrections** — Gap 5 closed, Phase 8 status corrected (`signal-forge` #1 to #3, and this snapshot's PR).

## Verified

- A real replay against `dev` on 2026-12-06: 15 events through the workflow and the pipeline, the replay queue empty afterwards, the live queue untouched. `replay-name` is a top-level key in the SQS message body, which the drain relies on.
- `signal-forge` CI green on #4 (mypy strict, pytest on 3.11 and 3.12 across four packages). `aws-event-pipeline-infra` CI green on #16 and on `main`; 100 tests and mypy passing locally on 2026-12-08.

## What is proven about determinism, and what is not

Proven, in-process (`tests/replay/test_replay_determinism.py`, Phase 7): for an ordered two-event sequence, a replay reproduces byte-identical dataset Parquet and identical projection rows, and leaves live sinks untouched.

Not proven:

- **Out-of-order and late events.** That test contains neither, so watermark advancement and late classification are not exercised by it.
- **Replay against the original live run.** The replay source delivers events in canonical `(event_timestamp, event_id)` order, because an SQS standard queue is unordered and at-least-once. The live consumer processes events in arrival order. Where arrival order differs from timestamp order, the two runs can classify events differently. Replay is therefore deterministic against itself, but is not yet shown to reproduce a live run. Whether that is acceptable, or the original arrival order must be preserved, is an open design decision.
- **The AWS path as a whole.** The 2026-12-06 run used no output sinks, so no dataset or projection comparison was made through AWS.

## Next

1. **Layer 4**, in two steps: an in-process test that feeds the same events in canonical and shuffled arrival order and compares detections, emissions and watermark trajectory; then the AWS end-to-end version once replay sinks exist in `dev`.
2. Write `docs/streaming-deployment.md`, and record the end-to-end "connected" demonstration from the Phase 8 plan.
3. Parking lot: split "unparseable" from "valid but unhandled type" in `consume_telemetry` before Phase 9; a test for the replay wrapper's logging initialisation; whether the library, not each host process, should initialise `ServiceContext`; merge `terraform_output` with `resolve_queue_url`; archive the three remaining standalone repositories; the multi-tenancy and 10,000-store phase; the MQTT transport decision (Gap 3); why the ingestion queue showed zero messages.
