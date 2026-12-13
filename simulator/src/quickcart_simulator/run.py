"""Command line entry point for the QuickCart simulator."""

from __future__ import annotations

import argparse
import logging

from .producer import publish_events


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Publish synthetic QuickCart order, inventory and rider events to Kafka."
    )
    parser.add_argument("--data-dir", default="data/raw/dark_store_custom_dataset")
    parser.add_argument("--brokers", default="localhost:9092")
    parser.add_argument("--events-per-second", type=float, default=5.0)
    parser.add_argument("--duration-seconds", type=int, default=60)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--rider-update-every", type=int, default=5)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    publish_events(
        data_dir=args.data_dir,
        brokers=args.brokers,
        events_per_second=args.events_per_second,
        duration_seconds=args.duration_seconds,
        seed=args.seed,
        rider_update_every=args.rider_update_every,
    )


if __name__ == "__main__":
    main()
