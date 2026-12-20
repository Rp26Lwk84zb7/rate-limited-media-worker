import argparse

from media_pipeline.infrai_queue import InfraiQueue


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish one ingested media asset")
    parser.add_argument("asset_id")
    parser.add_argument("creator_id")
    parser.add_argument("source_uri")
    parser.add_argument("--format", default="mp4", dest="output_format")
    args = parser.parse_args()
    payload = {
        "asset_id": args.asset_id,
        "creator_id": args.creator_id,
        "source_uri": args.source_uri,
        "output_format": args.output_format,
    }
    result = InfraiQueue().publish(payload, idempotency_key=f"ingest:{args.asset_id}")
    print("queued media asset", result)


if __name__ == "__main__":
    main()

