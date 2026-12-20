import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Protocol

from .models import AssetIngested, CreatorDelivery, QueuedMessage


class QueuePort(Protocol):
    def consume(self, *, max_messages: int, visibility_timeout: int) -> dict:
        """Fetch a bounded message batch."""

    def publish(self, payload: dict, *, idempotency_key: str) -> dict:
        """Publish a domain event once."""

    def ack(self, message_id: str) -> dict:
        """Mark a completed message."""


class StartRateLimiter:
    """Spaces processing starts across threads at a fixed global rate."""

    def __init__(self, jobs_per_second: float, clock=time.monotonic, sleep=time.sleep) -> None:
        if jobs_per_second <= 0:
            raise ValueError("jobs_per_second must be positive")
        self.interval = 1 / jobs_per_second
        self.clock = clock
        self.sleep = sleep
        self.next_start = 0.0
        self.lock = threading.Lock()

    def wait(self) -> None:
        with self.lock:
            now = self.clock()
            delay = max(0.0, self.next_start - now)
            if delay:
                self.sleep(delay)
                now = self.clock()
            self.next_start = max(now, self.next_start) + self.interval


class MediaQueueWorker:
    def __init__(
        self,
        queue: QueuePort,
        process_asset: Callable[[AssetIngested], str],
        *,
        concurrency: int = 4,
        jobs_per_second: float = 2,
        visibility_timeout: int = 120,
    ) -> None:
        self.queue = queue
        self.process_asset = process_asset
        self.concurrency = concurrency
        self.visibility_timeout = visibility_timeout
        self.rate_limiter = StartRateLimiter(jobs_per_second)

    def run_batch(self) -> int:
        data = self.queue.consume(
            max_messages=self.concurrency,
            visibility_timeout=self.visibility_timeout,
        )
        raw_messages = data.get("messages") or []
        messages = [QueuedMessage.from_data(item) for item in raw_messages]
        with ThreadPoolExecutor(max_workers=self.concurrency) as executor:
            list(executor.map(self._handle, messages))
        return len(messages)

    def _handle(self, message: QueuedMessage) -> None:
        job = AssetIngested.from_payload(message.payload)
        self.rate_limiter.wait()
        output_uri = self.process_asset(job)
        delivery = CreatorDelivery(job.asset_id, job.creator_id, output_uri)
        self.queue.publish(
            delivery.as_payload(),
            idempotency_key=f"delivery:{job.asset_id}:{job.output_format}",
        )
        self.queue.ack(message.message_id)
