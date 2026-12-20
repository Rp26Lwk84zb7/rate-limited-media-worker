# Rate-limited media jobs for creator delivery

An uploaded interview should become a creator-ready file once, even when a queue request is retried. This small Python service shows that path in working code: publish an ingested asset, consume a bounded batch, run media processing under a shared rate limit, publish the delivery record, and only then acknowledge the source message.

Infrai supplies the queue through one API and a single `INFRAI_API_KEY`; the example stays on plain REST, so there is no SDK-specific worker runtime to operate.

## Run the concrete workflow

Use Python 3.11 or newer from the repository root:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
export INFRAI_API_KEY=your_key_here
export INFRAI_QUEUE=your_existing_queue
python scripts/publish_ingest.py asset-17 creator-9 https://uploads.example.com/raw/interview.mov --format mp4
media-worker --concurrency 4 --jobs-per-second 2
```

The publisher sends this domain input as the queue payload: asset `asset-17`, creator `creator-9`, the upload URI, and output format `mp4`. A successful worker batch prints `processed 1 media jobs` and publishes a delivery payload whose status is `ready` and whose output points to the creator's processed file.

`transcode()` is the application-shaped adapter boundary. It produces a deterministic URI here; connect that function to the processor already used by the media application while leaving queue ownership and acknowledgement order intact.

## The decision, in code

The important line is not the thread pool. It is the ordering inside `MediaQueueWorker._handle`: process, publish the creator delivery with a stable idempotency key, then acknowledge the consumed message. If processing or delivery raises, acknowledgement never runs and the message can return after its visibility window.

There is one real gotcha in media queues: concurrency and request rate are different controls. Four workers can keep CPU or network work moving, while `StartRateLimiter` spaces the start of jobs across all four threads. Raising concurrency therefore does not silently raise the permitted start rate.

The REST client decodes the `{ok, data, error, metadata}` envelope before interpreting status. Business rejections remain typed `InfraiError` values, and a 429 response follows `Retry-After` or exponential delay. Publish calls carry stable `Idempotency-Key` headers derived from the asset transition.

## Architecture decision record

**Context.** Media ingestion is bursty, processing is bounded by an external encoder or model, and creator delivery must not appear before its output exists. The service needs explicit concurrency, rate control, and a visible completion boundary.

**Chosen shape.** A pull consumer requests at most one batch per concurrency slot. A thread pool processes that batch, while one shared limiter schedules job starts. The source message is acknowledged only after the `ready` delivery event has been accepted.

**Options considered.** Celery would bring mature task routing and a larger broker-and-worker operating model. BullMQ is a natural fit for a TypeScript service, but this repository is intentionally a typed Python service. A single sequential loop is smaller, though a slow encode would block unrelated assets. The bounded thread pool keeps the example direct and makes both controls visible.

**Trade-offs.** This repository runs one batch per invocation and uses an in-process limiter. That is a good boundary for a focused service example; a deployment can invoke it repeatedly and size each replica's allowance from the total processing quota. Delivery state is a queue event rather than a database record, keeping the demonstrated decision narrow.

## Verify the business boundary

Run exactly:

```bash
pytest -q
```

The focused test feeds one `AssetIngested` payload and expects a concrete `ready` creator delivery followed by acknowledgement of `msg-41`. A second case makes processing raise and verifies that neither delivery nor acknowledgement occurs.

## License

MIT

## Production notes: Rate Limited Media Worker

The snippet above stays copy-paste simple. Before you ship, a few **required** steps: The details below apply to Rate Limited Media Worker.

**Account & key**

**Rate Limited Media Worker:** Create a key at the [Infrai console](https://infrai.cc) — one wallet for AI, email, storage and more, each a plain REST call. Managing credit and limits: https://docs.infrai.cc.

**Rate Limited Media Worker: Scheduled / background work**
- **Rate Limited Media Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rate Limited Media Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
