import argparse
import time

from .infrai_queue import InfraiQueue
from .models import AssetIngested
from .queue_worker import MediaQueueWorker


def transcode(asset: AssetIngested) -> str:
    """Replace this local adapter with the media processor used by your application."""
    stem = asset.source_uri.rsplit("/", 1)[-1].rsplit(".", 1)[0]
    return f"https://media.example.com/creators/{asset.creator_id}/{stem}.{asset.output_format}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume one batch of media jobs")
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--jobs-per-second", type=float, default=2)
    args = parser.parse_args()
    worker = MediaQueueWorker(
        InfraiQueue(),
        transcode,
        concurrency=args.concurrency,
        jobs_per_second=args.jobs_per_second,
    )
    processed = worker.run_batch()
    print(f"processed {processed} media jobs")
    if processed == 0:
        time.sleep(1)


if __name__ == "__main__":
    main()

