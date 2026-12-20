from media_pipeline.models import AssetIngested
from media_pipeline.queue_worker import MediaQueueWorker


class RecordingQueue:
    def __init__(self) -> None:
        self.published: list[tuple[dict, str]] = []
        self.acked: list[str] = []

    def consume(self, *, max_messages: int, visibility_timeout: int) -> dict:
        assert max_messages == 1
        assert visibility_timeout == 120
        return {
            "messages": [
                {
                    "message_id": "msg-41",
                    "payload": {
                        "asset_id": "asset-17",
                        "creator_id": "creator-9",
                        "source_uri": "https://uploads.example.com/raw/interview.mov",
                        "output_format": "mp4",
                    },
                }
            ]
        }

    def publish(self, payload: dict, *, idempotency_key: str) -> dict:
        self.published.append((payload, idempotency_key))
        return {"message_id": "delivery-1"}

    def ack(self, message_id: str) -> dict:
        self.acked.append(message_id)
        return {}


def test_worker_publishes_creator_delivery_before_acknowledging() -> None:
    queue = RecordingQueue()

    def process(asset: AssetIngested) -> str:
        assert asset.asset_id == "asset-17"
        return "https://media.example.com/creator-9/interview.mp4"

    worker = MediaQueueWorker(queue, process, concurrency=1, jobs_per_second=1000)

    assert worker.run_batch() == 1
    assert queue.published == [
        (
            {
                "asset_id": "asset-17",
                "creator_id": "creator-9",
                "output_uri": "https://media.example.com/creator-9/interview.mp4",
                "status": "ready",
            },
            "delivery:asset-17:mp4",
        )
    ]
    assert queue.acked == ["msg-41"]


def test_worker_leaves_message_unacked_when_processing_fails() -> None:
    queue = RecordingQueue()

    def fail_processing(asset: AssetIngested) -> str:
        raise ValueError(f"invalid source for {asset.asset_id}")

    worker = MediaQueueWorker(queue, fail_processing, concurrency=1, jobs_per_second=1000)

    try:
        worker.run_batch()
    except ValueError:
        pass
    else:
        raise AssertionError("processing error should reach the worker host")

    assert queue.published == []
    assert queue.acked == []

