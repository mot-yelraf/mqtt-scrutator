"""Aggregate MQTT deliveries and broker telemetry into bounded snapshots."""

import hashlib
import re
from collections import OrderedDict, deque
from dataclasses import asdict, dataclass, field
from time import monotonic, time

TOPIC_LIMIT = 500
PAYLOAD_LIMIT = 16 * 1024
BUCKET_SECONDS = 5
BUCKETS = 600 // BUCKET_SECONDS
RATE_BUCKETS = 10 // BUCKET_SECONDS
SYS = "$SYS/broker/"
METRICS = {
    SYS + "clients/connected": "connected_clients",
    SYS + "subscriptions/count": "subscriptions",
    SYS + "retained messages/count": "retained_messages",
}
CONNECT = re.compile(r"^New client connected from (.+?) as (.+) \([pc][0-9], ")
DISCONNECT = re.compile(r"^Client (.+?)(?: \[[^\]]+\])? disconnected(?:[.:]|$)")
TIMESTAMP = re.compile(r"^\S+:\s+")


def clip(value: str, limit: int) -> str:
    """Bound the text displayed for a broker-supplied value."""
    return value if len(value) <= limit else value[:limit] + "…"


def topic_branch(topic: str) -> tuple[str, str]:
    """Identify the exact first level while bounding its display text."""
    prefix = topic.partition("/")[0]
    return hashlib.sha256(prefix.encode()).hexdigest(), clip(prefix, 320)


def decode_text(sample: bytes, truncated: bool) -> str | None:
    """Decode a text sample, allowing a clipped final UTF-8 character."""
    try:
        decoded = sample.decode("utf-8")
    except UnicodeDecodeError as exc:
        if not truncated or exc.reason != "unexpected end of data":
            return None
        decoded = sample[:exc.start].decode("utf-8")
    return decoded


def preview(payload: bytes) -> tuple[str, str]:
    """Classify and preview only a short prefix of the last delivered payload."""
    if not payload:
        return "empty", ""
    sample = payload[:160]
    truncated = len(payload) > len(sample)
    decoded = decode_text(sample, truncated)
    if decoded is None or any(not char.isprintable() and char not in "\r\n\t" for char in decoded):
        return "binary", sample[:16].hex(" ")
    return "text", " ".join(decoded.split()) + ("…" if truncated else "")


@dataclass
class Topic:
    """An observed topic within the current broker monitor."""

    name: str
    messages: int = 0
    retained: int = 0
    bytes: int = 0
    last_seen: float = 0
    last_bytes: int = 0
    qos: int = 0
    kind: str = ""
    preview: str = ""
    interval: float | None = None
    _prefix: str = ""
    _last_live: float | None = None
    _connection: int = 0
    _payload: bytes = b""

    def record(self, payload: bytes, qos: int, retained: bool, connection: int) -> None:
        """Update delivery statistics and smooth the live arrival interval."""
        if retained:
            self.retained += 1
        else:
            now = monotonic()
            if self._connection != connection:
                self.interval = self._last_live = None
                self._connection = connection
            if self._last_live is not None:
                delta = now - self._last_live
                self.interval = delta if self.interval is None else self.interval * .8 + delta * .2
            self._last_live = now
            self.messages += 1
            self.bytes += len(payload)
        self.last_seen = time()
        self.last_bytes, self.qos = len(payload), qos
        self.kind, self.preview = preview(payload)
        self._payload = payload[:PAYLOAD_LIMIT]

    def snapshot(self, key: str, connection: int | None) -> dict:
        """Expose the arrival interval only for the current live connection."""
        result = {key: value for key, value in asdict(self).items() if not key.startswith("_")}
        result["key"] = key
        if connection != self._connection:
            result["interval"] = None
        return result

    def payload_detail(self, key: str) -> dict:
        """Show the bounded last payload for one selected topic."""
        truncated = self.last_bytes > len(self._payload)
        decoded = decode_text(self._payload, truncated)
        if decoded is not None and re.search(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", decoded):
            decoded = None
        kind = "text" if self.last_bytes else "empty"
        if decoded is None:
            kind = "binary"
            decoded = self._payload[:16].hex(" ")
            truncated = self.last_bytes > 16
        return {
            "key": key, "name": self.name, "kind": kind,
            "value": decoded, "truncated": truncated,
            "last_bytes": self.last_bytes, "qos": self.qos,
        }


@dataclass
class DiscoveredTopic:
    """The filter picker's bounded representation of a delivered topic."""

    name: str
    branch_key: str
    branch_name: str


@dataclass
class Activity:
    """Maintain per-broker counters, a topic cache and a compact event history."""

    topics: OrderedDict[str, Topic] = field(default_factory=OrderedDict)
    discovered_topics: OrderedDict[str, DiscoveredTopic] = field(default_factory=OrderedDict)
    clients: OrderedDict[bytes, dict] = field(default_factory=OrderedDict)
    subscription_events: deque = field(default_factory=lambda: deque(maxlen=20))
    metrics: dict = field(default_factory=dict)
    messages: int = 0
    payload_bytes: int = 0
    retained: int = 0
    evictions: int = 0
    connection: int = 0
    first_bucket: int | None = None
    bins: OrderedDict[int, int | None] = field(default_factory=OrderedDict)

    def begin(self) -> None:
        """Start a new visible observation window when the traffic filter is granted."""
        self.connection += 1
        self.first_bucket = int(monotonic() // BUCKET_SECONDS)
        self.bins.clear()

    def reset_traffic(self) -> None:
        """Clear application measurements when the monitor's filters change."""
        self.topics.clear()
        self.messages = self.payload_bytes = self.retained = self.evictions = 0
        self.first_bucket = None
        self.bins.clear()

    def resume(self, paused_at: float) -> None:
        """Preserve earlier samples and mark paused buckets as unobserved."""
        if self.first_bucket is None:
            self.begin()
            return
        self.connection += 1
        current = int(monotonic() // BUCKET_SECONDS)
        paused_bucket = int(paused_at // BUCKET_SECONDS)
        for bucket in range(max(paused_bucket, current - BUCKETS), current):
            self.bins[bucket] = None
        while len(self.bins) > BUCKETS:
            self.bins.popitem(last=False)

    def discover_topic(self, topic: str) -> tuple[str, DiscoveredTopic]:
        """Track the latest names for the filter picker, including hidden deliveries."""
        key = hashlib.sha256(topic.encode()).hexdigest()
        entry = self.discovered_topics.pop(key, None)
        if entry is None:
            branch_key, branch_name = topic_branch(topic)
            entry = DiscoveredTopic(clip(topic, 320), branch_key, branch_name)
        self.discovered_topics[key] = entry
        if len(self.discovered_topics) > TOPIC_LIMIT:
            self.discovered_topics.popitem(last=False)
        return key, entry

    def record(self, topic: str, payload: bytes, qos: int, retained: bool, own_id: str) -> None:
        """Route system telemetry separately from application messages."""
        if topic.startswith("$SYS/"):
            self._system(topic, payload, own_id)
            return
        if retained:
            self.retained += 1
        else:
            self.messages += 1
            self.payload_bytes += len(payload)
            bucket = int(monotonic() // BUCKET_SECONDS)
            self.bins[bucket] = (self.bins.get(bucket) or 0) + 1
            if len(self.bins) > BUCKETS + 1:
                self.bins.popitem(last=False)
        key = hashlib.sha256(topic.encode()).hexdigest()
        entry = self.topics.pop(key, None)
        if entry is None:
            entry = Topic(clip(topic, 320), _prefix=clip(topic.partition("/")[0], 320))
        entry.record(payload, qos, retained, self.connection)
        self.topics[key] = entry
        if len(self.topics) > TOPIC_LIMIT:
            self.topics.popitem(last=False)
            self.evictions += 1

    def _system(self, topic: str, payload: bytes, own_id: str) -> None:
        metric = METRICS.get(topic)
        if metric and len(payload) <= 15 and payload.isdigit():
            self.metrics[metric] = {"value": int(payload), "seen": time()}
        if not topic.startswith(SYS + "log/") or len(payload) > 16384:
            return
        line = TIMESTAMP.sub("", payload.decode("utf-8", "replace"), count=1)
        now = time()
        if topic in (SYS + "log/N", SYS + "log/I"):
            connected = CONNECT.match(line)
            disconnected = DISCONNECT.match(line)
            if not (connected or disconnected):
                return
            client_id = connected[2] if connected else disconnected[1]
            if client_id == own_id:
                return
            key = hashlib.sha256(client_id.encode()).digest()
            previous = self.clients.pop(key, {})
            self.clients[key] = {
                "client": clip(client_id, 160),
                "address": clip(connected[1], 160) if connected else previous.get("address"),
                "event": "Connected" if connected else "Disconnected",
                "seen": now,
            }
            if len(self.clients) > 100:
                self.clients.popitem(last=False)
        elif topic in (SYS + "log/M/subscribe", SYS + "log/M/unsubscribe"):
            subscribing = topic.endswith("/subscribe")
            parts = line.split(" ", 2 if subscribing else 1)
            if len(parts) != (3 if subscribing else 2) or parts[0] == own_id:
                return
            if subscribing and parts[1] not in ("0", "1", "2"):
                return
            self.subscription_events.append({
                "client": clip(parts[0], 160),
                "filter": clip(parts[-1], 320),
                "event": "Subscribed" if subscribing else "Unsubscribed",
                "seen": now,
            })

    def summary(self, live: bool, *, paused_at: float | None = None) -> dict:
        """Return counts and a ten-minute window of completed traffic buckets."""
        now = int((monotonic() if paused_at is None else paused_at) // BUCKET_SECONDS)
        buckets = [
            self.bins.get(bucket, 0)
            if live and self.first_bucket is not None and bucket >= self.first_bucket else None
            for bucket in range(now - BUCKETS, now)
        ]
        rate_bins = [value for value in buckets[-RATE_BUCKETS:] if value is not None]
        return {
            "messages": self.messages, "payload_bytes": self.payload_bytes,
            "retained": self.retained, "topic_count": len(self.topics), "evictions": self.evictions,
            "trend": buckets,
            "bucket_seconds": BUCKET_SECONDS,
            "rate": sum(rate_bins) / (len(rate_bins) * BUCKET_SECONDS) if rate_bins else None,
            "metrics": dict(self.metrics),
        }

    def detail(self, query: str, *, live: bool = True, selected_topic: str | None = None) -> dict:
        """Return a searchable view of the cache and observations, newest first."""
        query = query.casefold()
        matching = [(key, topic) for key, topic in reversed(self.topics.items())
                    if query in topic.name.casefold()]
        connection = self.connection if live else None
        payload = None
        if selected_topic is not None and (selected := self.topics.get(selected_topic)):
            payload = selected.payload_detail(selected_topic)
        return {
            "matches": len(matching),
            "topics": [topic.snapshot(key, connection) for key, topic in matching[:60]],
            "selected_payload": payload,
            "topic_prefixes": sorted({topic._prefix for topic in self.topics.values()}),
            "clients": list(reversed(self.clients.values()))[:30],
            "subscription_events": list(reversed(self.subscription_events)),
        }
