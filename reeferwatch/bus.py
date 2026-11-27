"""Message transports.

MemoryBus  in-process topics, used by the local mock and the tests.
KafkaBus   the shared Kafka cluster, used when the pipeline runs on Condense.
HttpSink   POSTs each message as JSON, for an HTTP input connector.

All three expose publish(topic, msg, key=None).
"""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.request
from collections import defaultdict
from typing import Callable

from . import config

log = logging.getLogger("reeferwatch.bus")
Handler = Callable[[str, dict], None]


class MemoryBus:
    """Synchronous in-process pub/sub. Handlers run in the publisher's thread."""

    def __init__(self):
        self._subs: dict[str, list[Handler]] = defaultdict(list)
        self._taps: list[Handler] = []

    def subscribe(self, topic: str, handler: Handler) -> None:
        self._subs[topic].append(handler)

    def tap(self, handler: Handler) -> None:
        """Receive every message on every topic (used for the pipeline panel)."""
        self._taps.append(handler)

    def publish(self, topic: str, msg: dict, key: str | None = None) -> None:
        for tap in self._taps:
            tap(topic, msg)
        for handler in self._subs.get(topic, ()):
            handler(topic, msg)


def _kafka_settings() -> dict:
    bootstrap = config.get("RW_KAFKA_BOOTSTRAP")
    if not bootstrap:
        raise SystemExit("Kafka bootstrap is not set (RW_KAFKA_BOOTSTRAP). See README, 'Configuration'.")
    user, password = config.get("RW_KAFKA_USERNAME"), config.get("RW_KAFKA_PASSWORD")
    for value in (bootstrap, user, password):
        config.register_secret(value)
    protocol = config.get("RW_KAFKA_SECURITY_PROTOCOL", "SASL_SSL" if user else "PLAINTEXT").upper()
    settings: dict = {
        "bootstrap_servers": [b.strip() for b in bootstrap.split(",") if b.strip()],
        "security_protocol": protocol,
        "reconnect_backoff_ms": 500,
        "reconnect_backoff_max_ms": 15000,
        "request_timeout_ms": 30000,
    }
    if protocol.startswith("SASL"):
        settings["sasl_mechanism"] = config.get("RW_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512").upper()
        settings["sasl_plain_username"] = user
        settings["sasl_plain_password"] = password
    ca_file = config.get("RW_KAFKA_CA_FILE")
    if ca_file:
        settings["ssl_cafile"] = ca_file
    return settings


class KafkaBus:
    """Thin wrapper over kafka-python with reconnect and backoff."""

    def __init__(self, client_id: str):
        self.client_id = client_id
        self._settings = _kafka_settings()
        self._producer = None
        self._lock = threading.Lock()

    def _get_producer(self):
        from kafka import KafkaProducer
        with self._lock:
            if self._producer is None:
                self._producer = KafkaProducer(
                    client_id=self.client_id, acks=1, retries=5, linger_ms=50,
                    value_serializer=lambda m: json.dumps(m, separators=(",", ":")).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8") if k else None,
                    **self._settings)
            return self._producer

    def publish(self, topic: str, msg: dict, key: str | None = None) -> None:
        try:
            self._get_producer().send(topic, value=msg, key=key or msg.get("truck_id"))
        except Exception as exc:  # broker outage: drop this message, rebuild the client
            log.warning("publish to %s failed (%s); will reconnect", topic, type(exc).__name__)
            with self._lock:
                producer, self._producer = self._producer, None
            if producer is not None:
                try:
                    producer.close(timeout=1)
                except Exception:
                    pass
            time.sleep(1.0)

    def flush(self) -> None:
        if self._producer is not None:
            self._producer.flush(timeout=5)

    def consume(self, topic_names: list[str], group_id: str, handler: Handler,
                stop: threading.Event, offset_reset: str = "latest") -> None:
        """Blocking consume loop. Reconnects with backoff until `stop` is set."""
        from kafka import KafkaConsumer
        backoff = 1.0
        while not stop.is_set():
            consumer = None
            try:
                consumer = KafkaConsumer(
                    *topic_names, group_id=group_id, client_id=self.client_id,
                    auto_offset_reset=offset_reset, enable_auto_commit=True,
                    consumer_timeout_ms=1000, **self._settings)
                log.info("consuming %s as group %s", ", ".join(topic_names), group_id)
                backoff = 1.0
                while not stop.is_set():
                    for record in consumer:
                        try:
                            msg = json.loads(record.value)
                        except (ValueError, TypeError):
                            continue
                        if isinstance(msg, dict):
                            handler(record.topic, msg)
                        if stop.is_set():
                            break
            except Exception as exc:
                log.warning("consumer error (%s: %s); retrying in %.0f s", type(exc).__name__, exc, backoff)
                stop.wait(backoff)
                backoff = min(backoff * 2, 30.0)
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except Exception:
                        pass


class HttpSink:
    """Publishes by POSTing JSON to one URL (an HTTP input connector in webhook mode)."""

    def __init__(self, url: str, header: str = ""):
        config.register_secret(url)
        self.url = url
        self.headers = {"Content-Type": "application/json"}
        if ":" in header:
            name, _, value = header.partition(":")
            config.register_secret(value.strip())
            self.headers[name.strip()] = value.strip()

    def publish(self, topic: str, msg: dict, key: str | None = None) -> None:
        data = json.dumps(msg, separators=(",", ":")).encode("utf-8")
        req = urllib.request.Request(self.url, data=data, headers=self.headers, method="POST")
        try:
            urllib.request.urlopen(req, timeout=5).close()
        except Exception as exc:
            log.warning("HTTP publish failed (%s)", type(exc).__name__)

    def flush(self) -> None:
        pass
