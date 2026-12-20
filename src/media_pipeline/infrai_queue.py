import os
import time
from collections.abc import Callable
from typing import Any

import requests

BASE_URL = "https://api.infrai.cc"


class InfraiError(Exception):
    def __init__(self, code: str, detail: dict[str, Any], status: int) -> None:
        super().__init__(f"{code}: {detail.get('message', 'request rejected')}")
        self.code = code
        self.detail = detail
        self.status = status


class InfraiQueue:
    """Small REST client for the three queue operations used by this worker."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        queue: str | None = None,
        sleep: Callable[[float], None] = time.sleep,
        max_attempts: int = 4,
    ) -> None:
        self.api_key = api_key or os.environ["INFRAI_API_KEY"]
        self.queue = queue or os.environ["INFRAI_QUEUE"]
        self.sleep = sleep
        self.max_attempts = max_attempts

    def consume(self, *, max_messages: int, visibility_timeout: int) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/queue/consume",
            body={"queue": self.queue, "max_messages": max_messages, "visibility_timeout": visibility_timeout},
        )

    def publish(self, payload: dict[str, Any], *, idempotency_key: str) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/queue/publish",
            body={"queue": self.queue, "payload": payload},
            idempotency_key=idempotency_key,
        )

    def ack(self, message_id: str) -> dict[str, Any]:
        return self._request(
            method="POST",
            path="/v1/queue/ack",
            body={"queue": self.queue, "message_id": message_id},
            idempotency_key=f"ack:{message_id}",
        )

    def _request(
        self,
        *,
        method: str,
        path: str,
        body: dict[str, Any],
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {self.api_key}"}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key

        for attempt in range(self.max_attempts):
            response = requests.request(
                method=method,
                url=f"{BASE_URL}{path}",
                json=body,
                headers=headers,
                timeout=30,
            )
            envelope = response.json()
            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                if response.status_code == 429 and attempt + 1 < self.max_attempts:
                    retry_after = response.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after else 2**attempt
                    self.sleep(delay)
                    continue
                raise InfraiError(
                    str(error.get("code", "unknown")),
                    error,
                    response.status_code,
                )
            if response.status_code >= 500:
                response.raise_for_status()
            data = envelope.get("data")
            return data if isinstance(data, dict) else {}

        raise RuntimeError("retry attempts exhausted")
