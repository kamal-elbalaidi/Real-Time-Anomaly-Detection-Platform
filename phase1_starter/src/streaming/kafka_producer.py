from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
from pathlib import Path
from typing import Any

from confluent_kafka import Producer

LOGGER = logging.getLogger("air_quality.kafka_producer")
TOPIC = "raw_data"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run the sensor simulator and publish each JSON reading to the "
            "Kafka raw_data topic."
        )
    )
    parser.add_argument(
        "--bootstrap-server",
        default="localhost:9092",
        help="Kafka bootstrap server. Default: localhost:9092",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Seconds between simulator batches. Default: 1.0",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=0,
        help="Number of simulator batches; 0 runs until Ctrl+C. Default: 0",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=0.05,
        help="Synthetic anomaly probability from 0 to 1. Default: 0.05",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for repeatable test data.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help=(
            "Optional JSONL file to which the simulator also appends readings. "
            "For example: data/simulated_readings.jsonl"
        ),
    )
    args = parser.parse_args()

    if args.interval < 0:
        parser.error("--interval must be greater than or equal to 0")
    if args.max_batches < 0:
        parser.error("--max-batches must be greater than or equal to 0")
    if not 0.0 <= args.anomaly_rate <= 1.0:
        parser.error("--anomaly-rate must be between 0 and 1")
    if not args.bootstrap_server.strip():
        parser.error("--bootstrap-server cannot be empty")

    return args


def delivery_report(stats: dict[str, int]):
    """Build a callback that records Kafka delivery results."""

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            stats["failed"] += 1
            LOGGER.error("Delivery failed: %s", error)
            return

        stats["delivered"] += 1
        LOGGER.info(
            "Delivered topic=%s partition=%s offset=%s",
            message.topic(),
            message.partition(),
            message.offset(),
        )

    return on_delivery


def build_simulator_command(args: argparse.Namespace) -> list[str]:
    """Build a command for the existing simulator without changing its code."""
    project_root = Path(__file__).resolve().parents[2]
    simulator_path = project_root / "src" / "data_generator" / "sensor_simulator.py"

    if not simulator_path.is_file():
        raise FileNotFoundError(f"Sensor simulator not found: {simulator_path}")

    command = [
        sys.executable,
        "-u",  # Keep JSON Lines flowing immediately through the stdout pipe.
        str(simulator_path),
        "--interval",
        str(args.interval),
        "--max-batches",
        str(args.max_batches),
        "--anomaly-rate",
        str(args.anomaly_rate),
    ]
    if args.seed is not None:
        command.extend(["--seed", str(args.seed)])
    if args.output is not None:
        output_path = args.output
        if not output_path.is_absolute():
            output_path = project_root / output_path
        command.extend(["--output", str(output_path)])

    return command


def publish_readings(args: argparse.Namespace) -> int:
    stats = {"delivered": 0, "failed": 0, "invalid": 0}
    on_delivery = delivery_report(stats)

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_server,
            "client.id": "air-quality-sensor-producer",
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 30000,
        }
    )

    command = build_simulator_command(args)
    LOGGER.info("Starting simulator and publishing to Kafka topic '%s'.", TOPIC)
    LOGGER.info("Kafka bootstrap server: %s", args.bootstrap_server)

    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        bufsize=1,
    )

    try:
        if process.stdout is None:
            raise RuntimeError("Could not read simulator standard output.")

        for raw_line in process.stdout:
            line = raw_line.strip()
            if not line:
                continue

            try:
                reading = json.loads(line)
                if not isinstance(reading, dict):
                    raise ValueError("JSON record must be an object")
                sensor_id = reading.get("sensor_id")
                if not isinstance(sensor_id, str) or not sensor_id:
                    raise ValueError("JSON record has no valid sensor_id")
            except (json.JSONDecodeError, ValueError) as exc:
                stats["invalid"] += 1
                LOGGER.warning("Skipping invalid simulator output: %s", exc)
                continue

            # The sensor_id key keeps each sensor's messages consistently keyed.
            while True:
                try:
                    producer.produce(
                        TOPIC,
                        key=sensor_id.encode("utf-8"),
                        value=line.encode("utf-8"),
                        on_delivery=on_delivery,
                    )
                    break
                except BufferError:
                    # Let librdkafka deliver queued messages before retrying.
                    producer.poll(0.5)

            producer.poll(0)

    except KeyboardInterrupt:
        LOGGER.info("Stopping requested; shutting down the simulator...")
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if process.stdout is not None:
            process.stdout.close()

    simulator_return_code = process.returncode
    if simulator_return_code not in (0, -15):
        LOGGER.error("Sensor simulator exited with code %s.", simulator_return_code)

    LOGGER.info("Waiting for pending Kafka deliveries...")
    remaining = producer.flush(30)
    LOGGER.info(
        "Producer summary: delivered=%d failed=%d invalid=%d pending=%d",
        stats["delivered"],
        stats["failed"],
        stats["invalid"],
        remaining,
    )

    if remaining > 0 or stats["failed"] > 0 or simulator_return_code not in (0, -15):
        return 1
    return 0


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args()

    try:
        return publish_readings(args)
    except FileNotFoundError as exc:
        LOGGER.error("%s", exc)
        return 1
    except KeyboardInterrupt:
        LOGGER.info("Producer stopped by user.")
        return 0
    except Exception:
        LOGGER.exception("Kafka producer failed.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
