from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class AssetIngested:
    asset_id: str
    creator_id: str
    source_uri: str
    output_format: str

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> "AssetIngested":
        fields = ("asset_id", "creator_id", "source_uri", "output_format")
        values = {field: payload.get(field) for field in fields}
        if not all(isinstance(value, str) and value for value in values.values()):
            raise ValueError("media job requires non-empty asset, creator, source, and format values")
        return cls(**values)


@dataclass(frozen=True)
class QueuedMessage:
    message_id: str
    payload: Mapping[str, Any]

    @classmethod
    def from_data(cls, data: Mapping[str, Any]) -> "QueuedMessage":
        message_id = data.get("message_id")
        payload = data.get("payload")
        if not isinstance(message_id, str) or not isinstance(payload, Mapping):
            raise ValueError("queue message must contain message_id and payload")
        return cls(message_id=message_id, payload=payload)


@dataclass(frozen=True)
class CreatorDelivery:
    asset_id: str
    creator_id: str
    output_uri: str
    status: str = "ready"

    def as_payload(self) -> dict[str, str]:
        return {
            "asset_id": self.asset_id,
            "creator_id": self.creator_id,
            "output_uri": self.output_uri,
            "status": self.status,
        }

