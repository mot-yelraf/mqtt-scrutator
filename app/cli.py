"""Collect a short JSON summary using the same MQTT monitor as the dashboard."""

import argparse
import getpass
import json
import time

from pydantic import ValidationError

from app.services.brokers import BrokerInput, BrokerMonitor


def main(argv: list[str] | None = None) -> None:
    """Wait a bounded number of seconds, then print one summary."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--username")
    parser.add_argument("--topic-filter", default="#")
    parser.add_argument("--seconds", type=int, choices=range(1, 121), metavar="1–120", default=10)
    args = parser.parse_args(argv)
    try:
        options = BrokerInput(
            host=args.host, port=args.port, tls=args.tls, username=args.username,
            password=getpass.getpass("MQTT password: ") if args.username else None,
            topic_filter=args.topic_filter,
        )
    except ValidationError as exc:
        fields = ", ".join(".".join(map(str, item["loc"])) for item in exc.errors())
        parser.error(f"Invalid MQTT connection parameters ({fields})")
    monitor = BrokerMonitor(options)
    try:
        monitor.start()
        time.sleep(args.seconds)
        result = monitor.snapshot("")
        print(json.dumps(result, ensure_ascii=True))
    finally:
        monitor.close()
    if result["state"] != "Connected" or result["traffic"] != "Granted":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
