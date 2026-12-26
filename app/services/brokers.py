"""Connect to explicitly configured brokers and manage read-only MQTT monitors."""

import ssl
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from time import monotonic
from typing import Literal

import paho.mqtt.client as mqtt
from paho.mqtt.matcher import MQTTMatcher
from pydantic import BaseModel, ConfigDict

from app.services.activity import Activity, topic_branch
from app.services.broker_profiles import (
    MAX_BROKERS,
    BrokerCredentials,
    BrokerCredentialStore,
    BrokerFilters,
    BrokerInput,
    BrokerProfile,
    BrokerProfileStore,
)
from pwaf_foundation.errors import DomainError

CONNECTION_EVENT_LIMIT = 20
SYSTEM_FILTER = "$SYS/#"
CREDENTIALS_REJECTED = "Broker rejected the credentials or access."
CREDENTIALS_REQUIRED = "Enter the broker credentials to connect."
ConnectionEventKind = Literal["Broker disconnected", "Broker reconnected"]
MonitorAction = Literal["start", "pause", "restart"]


def topic_matcher(filters: list[str]) -> MQTTMatcher:
    """Compile topic filters once for incoming deliveries."""
    matcher = MQTTMatcher()
    for topic_filter in filters:
        matcher[topic_filter] = topic_filter
    return matcher


class BrokerInfo(BaseModel):
    """Public monitor identity and connection status."""

    id: str
    name: str
    host: str
    port: int
    tls: bool
    topic_filter: str
    excluded_topics: list[str]
    paused: bool
    needs_credentials: bool
    credentials_saved: bool | None
    state: Literal["Connecting", "Connected", "Retrying", "Credentials required"]
    status_message: str
    traffic: Literal["Pending", "Granted", "Denied"]
    system: Literal["Pending", "Granted", "Denied"]
    event_number: int
    event: ConnectionEventKind | None


class ConnectionEvent(BaseModel):
    """An ordered connection transition observed by a monitor."""

    model_config = ConfigDict(frozen=True)
    number: int
    event: ConnectionEventKind


class TelemetryValue(BaseModel):
    """A numeric broker metric and when it was received."""

    value: int
    seen: float


class BrokerSummary(BrokerInfo):
    """Compact counters and the latest rolling rate samples."""

    messages: int
    payload_bytes: int
    retained: int
    topic_count: int
    evictions: int
    trend: list[int | None]
    bucket_seconds: int
    rate: float | None
    metrics: dict[str, TelemetryValue]
    connection_events: list[ConnectionEvent]


class TopicSummary(BaseModel):
    """Latest delivery and aggregate timings for an observed topic."""

    key: str
    name: str
    messages: int
    retained: int
    bytes: int
    last_seen: float
    last_bytes: int
    qos: int
    kind: Literal["empty", "text", "binary"]
    preview: str
    interval: float | None


class TopicPayload(BaseModel):
    """Last delivery for the selected topic."""

    key: str
    name: str
    kind: Literal["empty", "text", "binary"]
    value: str
    truncated: bool
    last_bytes: int
    qos: int


class ClientObservation(BaseModel):
    """Most recent observed broker event for a client."""

    client: str
    address: str | None
    event: Literal["Connected", "Disconnected"]
    seen: float


class SubscriptionObservation(BaseModel):
    """A subscribe or unsubscribe event reported by the broker."""

    client: str
    filter: str
    event: Literal["Subscribed", "Unsubscribed"]
    seen: float


class BrokerDetail(BrokerSummary):
    """Selected broker snapshot with recent topic and discovery detail."""

    matches: int
    topics: list[TopicSummary]
    selected_payload: TopicPayload | None
    topic_prefixes: list[str]
    clients: list[ClientObservation]
    subscription_events: list[SubscriptionObservation]


class TopicChoice(BaseModel):
    """A selectable topic name and any saved filter covering it."""

    key: str
    name: str
    branch_key: str | None
    covered_by: list[str]


class TopicChoices(BaseModel):
    """The filter editor's choices and current selections."""

    topics: list[TopicChoice]
    branches: dict[str, str]
    hidden_topics: dict[str, str]
    hidden_branches: dict[str, str]
    excluded_topics: list[str]


class BrokerMonitor:
    """Own an independent Paho network thread and a lock-protected summary."""

    def __init__(
        self, options: BrokerInput | BrokerProfile, credentials: BrokerCredentials | None = None,
    ) -> None:
        if isinstance(options, BrokerInput):
            credentials = options.credentials()
            options = BrokerProfile.from_input(options)
        self.profile = options
        self.client_id = "mqttprof-" + options.id[:14]
        endpoint = f"[{options.host}]" if ":" in options.host else options.host
        self.name = options.name.strip() or f"{endpoint}:{options.port}"
        self.included = topic_matcher([options.topic_filter])
        self.excluded = topic_matcher(options.excluded_topics)
        self.activity = Activity()
        self.paused_at: float | None = None
        self.lock = threading.RLock()
        awaiting_credentials = options.authenticated and credentials is None
        self.state = "Credentials required" if awaiting_credentials else "Connecting"
        self.status_message = CREDENTIALS_REQUIRED if awaiting_credentials else ""
        self.credentials_saved: bool | None = False if options.authenticated else None
        self.traffic = self.system = "Pending"
        self.connection_events: deque[ConnectionEvent] = deque(maxlen=CONNECTION_EVENT_LIMIT)
        self.was_connected = False
        self.subscription_ids: dict[int, str] = {}
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, self.client_id,
                                  protocol=mqtt.MQTTv311)
        if options.tls:
            self.client.tls_set_context(ssl.create_default_context())
        if credentials is not None:
            self._set_credentials(credentials)
        self.client.connect_timeout = 5
        self.client.reconnect_delay_set(min_delay=1, max_delay=30)
        self.client.on_connect = self._connected
        self.client.on_connect_fail = self._connect_failed
        self.client.on_disconnect = self._disconnected
        self.client.on_subscribe = self._subscribed
        self.client.on_message = self._message

    @property
    def id(self) -> str:
        return self.profile.id

    @property
    def needs_credentials(self) -> bool:
        return self.profile.authenticated and (
            self.state == "Credentials required" or self.status_message == CREDENTIALS_REJECTED
        )

    def _set_credentials(self, credentials: BrokerCredentials) -> None:
        password = credentials.password
        self.client.username_pw_set(
            credentials.username, password.get_secret_value() if password is not None else None,
        )

    def connect_with_credentials(self, credentials: BrokerCredentials) -> None:
        """Start an idle profile or replace credentials rejected by the broker."""
        with self.lock:
            if not self.needs_credentials:
                raise DomainError(
                    "credentials_not_needed", "This broker is already configured.", 409,
                )
            retrying = self.state != "Credentials required"
        if retrying:
            self.close()
        with self.lock:
            self._set_credentials(credentials)
            self.state, self.status_message = "Connecting", ""
            try:
                self.start()
            except DomainError:
                self.client.username_pw_set(None)
                self.state, self.status_message = "Credentials required", CREDENTIALS_REQUIRED
                raise

    def start(self) -> None:
        """Schedule connection attempts without blocking on the network."""
        self.client.connect_async(self.profile.host, self.profile.port, keepalive=20)
        if self.client.loop_start() != mqtt.MQTT_ERR_SUCCESS:
            raise DomainError("monitor_start", "Could not start the MQTT monitor.", 503)

    def close(self) -> None:
        """Disconnect and join the owned network worker."""
        try:
            self.client.disconnect()
        finally:
            self.client.loop_stop()

    def _record_connection_event(self, event: ConnectionEventKind) -> None:
        number = self.connection_events[-1].number + 1 if self.connection_events else 1
        self.connection_events.append(ConnectionEvent(number=number, event=event))

    def set_filters(self, options: BrokerFilters) -> dict:
        """Replace the traffic filters on the existing worker."""
        with self.lock:
            previous = self.profile.topic_filter
            filters = options.model_dump()
            if all(getattr(self.profile, key) == value for key, value in filters.items()):
                return self.info()
            self.profile = self.profile.model_copy(update=filters)
            self.included = topic_matcher([options.topic_filter])
            self.excluded = topic_matcher(options.excluded_topics)
            self.activity.reset_traffic()
            if self.state == "Connected" and options.topic_filter != previous:
                # Only the latest traffic subscription can update the status.
                self.subscription_ids = {
                    mid: kind for mid, kind in self.subscription_ids.items() if kind != "traffic"
                }
                if self._subscribe(self.client, "traffic", options.topic_filter):
                    self.client.unsubscribe(previous)
            elif self.traffic == "Granted" and self.paused_at is None:
                self.activity.begin()
            return self.info()

    def control(self, action: MonitorAction) -> dict:
        """Pause traffic collection, resume it, or start a fresh history."""
        with self.lock:
            if action == "pause":
                if self.paused_at is None:
                    self.paused_at = monotonic()
            elif action == "restart" or self.paused_at is not None:
                paused_at, self.paused_at = self.paused_at, None
                if action == "restart":
                    self.activity.reset_traffic()
                if self.traffic == "Granted":
                    if action == "start" and paused_at is not None:
                        self.activity.resume(paused_at)
                    else:
                        self.activity.begin()
            return self.info()

    def _subscribe(self, client: mqtt.Client, kind: str, topic_filter: str) -> bool:
        result, mid = client.subscribe(topic_filter, qos=2 if kind == "traffic" else 0)
        queued = result == mqtt.MQTT_ERR_SUCCESS
        setattr(self, kind, "Pending" if queued or result == mqtt.MQTT_ERR_NO_CONN else "Denied")
        if queued:
            self.subscription_ids[mid] = kind
        return queued

    def _connected(self, client, userdata, flags, reason, properties):
        with self.lock:
            if reason.is_failure:
                self.state = "Retrying"
                self.status_message = (
                    CREDENTIALS_REJECTED
                    if str(reason) in ("Bad user name or password", "Not authorized")
                    else "Broker refused the MQTT connection."
                )
                return
            if self.was_connected:
                self._record_connection_event("Broker reconnected")
            self.was_connected = True
            self.state, self.status_message = "Connected", ""
            self.subscription_ids.clear()
            self.activity.metrics.clear()
            self._subscribe(client, "traffic", self.profile.topic_filter)
            self._subscribe(client, "system", SYSTEM_FILTER)

    def _connect_failed(self, client, userdata):
        with self.lock:
            if not self.status_message:
                self.status_message = "Could not reach the broker. Check the address, port and TLS."
            self.state = "Retrying"

    def _disconnected(self, client, userdata, flags, reason, properties):
        with self.lock:
            if self.state == "Connected":
                self._record_connection_event("Broker disconnected")
                self.status_message = "Connection lost. Retrying automatically."
            self.state = "Retrying"
            self.traffic = self.system = "Pending"

    def _subscribed(self, client, userdata, mid, reasons, properties):
        with self.lock:
            attribute = self.subscription_ids.pop(mid, None)
            if attribute is not None:
                granted = bool(reasons) and not reasons[0].is_failure
                setattr(self, attribute, "Granted" if granted else "Denied")
                if attribute == "traffic" and granted and self.paused_at is None:
                    self.activity.begin()

    def _message(self, client, userdata, message):
        with self.lock:
            topic = message.topic
            if not topic.startswith("$SYS/"):
                if self.paused_at is not None or not next(self.included.iter_match(topic), False):
                    return
                key, entry = self.activity.discover_topic(topic)
                if (key in self.profile.hidden_topics or
                        entry.branch_key in self.profile.hidden_branches or
                        next(self.excluded.iter_match(topic), False)):
                    return
            self.activity.record(topic, message.payload, message.qos, message.retain,
                                 self.client_id)

    def info(self) -> dict:
        """Provide connection identity and status with no credential fields."""
        latest = self.connection_events[-1] if self.connection_events else None
        return {
            "id": self.id, "name": self.name, "host": self.profile.host, "port": self.profile.port,
            "tls": self.profile.tls, "topic_filter": self.profile.topic_filter, "state": self.state,
            "excluded_topics": list(self.profile.excluded_topics),
            "needs_credentials": self.needs_credentials,
            "credentials_saved": self.credentials_saved,
            "paused": self.paused_at is not None,
            "status_message": self.status_message, "traffic": self.traffic, "system": self.system,
            "event": latest.event if latest else None,
            "event_number": latest.number if latest else 0,
        }

    def snapshot(self, query: str | None = None, selected_topic: str | None = None) -> dict:
        """Read summary and optional detail atomically with respect to deliveries."""
        with self.lock:
            live = self.traffic == "Granted"
            visible = live or self.paused_at is not None
            summary = self.info() | self.activity.summary(visible, paused_at=self.paused_at) | {
                "connection_events": [event.model_dump() for event in self.connection_events],
            }
            return summary if query is None else summary | self.activity.detail(
                query, live=visible, selected_topic=selected_topic,
            )

    def topic_choices(self) -> dict:
        """List observed and saved topic choices for the filter editor."""
        with self.lock:
            discovered = self.activity.discovered_topics
            branches = self.profile.hidden_branches.copy()
            names = self.profile.hidden_topics | {
                key: entry.name for key, entry in discovered.items()
            }
            choices = []
            for key, name in names.items():
                entry = discovered.get(key)
                branch_key = None
                if entry is not None:
                    branch_key = entry.branch_key
                    branches[branch_key] = entry.branch_name
                elif len(name) <= 320 or "/" in name:
                    branch_key, branch_name = topic_branch(name)
                    branches[branch_key] = branch_name
                choices.append({
                    "key": key,
                    "name": name,
                    "branch_key": branch_key,
                    "covered_by": list(self.excluded.iter_match(name)) if len(name) <= 320 else [],
                })
            return {
                "topics": choices,
                "branches": branches,
                "hidden_topics": self.profile.hidden_topics.copy(),
                "hidden_branches": self.profile.hidden_branches.copy(),
                "excluded_topics": self.profile.excluded_topics.copy(),
            }


class BrokerRegistry:
    """Manage live monitors, saved profiles, and their OS keyring entries."""

    def __init__(
        self, profiles: BrokerProfileStore | None = None,
        credentials: BrokerCredentialStore | None = None,
    ) -> None:
        self.monitors: dict[str, BrokerMonitor] = {}
        self.stopping: set[str] = set()
        self.lock = threading.Lock()
        self.profiles = profiles
        self.credentials = credentials

    def restore(self) -> None:
        """Reopen saved profiles and start monitors whose credentials are available."""
        if self.profiles is None:
            return
        for profile in self.profiles.load():
            credentials = (
                self.credentials.load(profile)
                if self.credentials is not None and profile.authenticated else None
            )
            monitor = BrokerMonitor(profile, credentials)
            self.monitors[profile.id] = monitor
            if credentials is not None:
                monitor.credentials_saved = True
            if not monitor.needs_credentials:
                monitor.start()

    def _save(self, profile: BrokerProfile | None = None, *, exclude: str = "") -> None:
        if self.profiles is not None:
            profiles = {
                key: monitor.profile for key, monitor in self.monitors.items() if key != exclude
            }
            if profile is not None:
                profiles[profile.id] = profile
            self.profiles.save(list(profiles.values()))

    def _check_duplicate(self, profile: BrokerProfile) -> None:
        if any(
            entry.id != profile.id and entry.profile.endpoint_filter == profile.endpoint_filter
            for entry in self.monitors.values()
        ):
            raise DomainError("duplicate_broker", "This broker and filter are already listed.", 409)

    def _monitor(self, key: str) -> BrokerMonitor:
        monitor = self.monitors.get(key)
        if monitor is None:
            raise DomainError("broker_missing", "Broker monitor was not found.", 404)
        return monitor

    def add(self, options: BrokerInput) -> dict:
        """Start one independent connection for the validated endpoint and filter."""
        with self.lock:
            if len(self.monitors) + len(self.stopping) >= MAX_BROKERS:
                raise DomainError("broker_limit", "Up to 12 brokers can be monitored at once.", 409)
            profile, credentials = BrokerProfile.from_input(options), options.credentials()
            self._check_duplicate(profile)
            monitor = BrokerMonitor(profile, credentials)
            try:
                monitor.start()
                self._save(profile)
            except DomainError:
                monitor.close()
                raise
            if credentials is not None and self.credentials is not None:
                monitor.credentials_saved = self.credentials.save(profile, credentials)
            self.monitors[monitor.id] = monitor
            with monitor.lock:
                return monitor.info()

    def set_filters(self, key: str, options: BrokerFilters) -> dict:
        """Update an existing monitor without changing its connection settings."""
        with self.lock:
            monitor = self._monitor(key)
            options = options.model_copy(update={
                field: getattr(monitor.profile, field)
                for field in ("hidden_topics", "hidden_branches")
                if field not in options.model_fields_set
            })
            profile = monitor.profile.model_copy(update=options.model_dump())
            self._check_duplicate(profile)
            if profile != monitor.profile:
                self._save(profile)
            return monitor.set_filters(options)

    def set_credentials(self, key: str, credentials: BrokerCredentials) -> dict:
        """Connect an existing profile and save its credentials when possible."""
        with self.lock:
            monitor = self._monitor(key)
            monitor.connect_with_credentials(credentials)
            saved = self.credentials is not None and self.credentials.save(
                monitor.profile, credentials,
            )
            with monitor.lock:
                monitor.credentials_saved = saved
                return monitor.info()

    def snapshots(self) -> list[dict]:
        """Read compact summaries for the broker list."""
        with self.lock:
            return [monitor.snapshot() for monitor in self.monitors.values()]

    def control(self, key: str, action: MonitorAction) -> dict:
        """Apply a collection action to the selected broker."""
        with self.lock:
            return self._monitor(key).control(action)

    def detail(self, key: str, query: str, selected_topic: str | None = None) -> dict:
        """Look up one monitor and return its expanded snapshot."""
        with self.lock:
            return self._monitor(key).snapshot(query, selected_topic)

    def topic_choices(self, key: str) -> dict:
        """Look up topic choices for one broker."""
        with self.lock:
            return self._monitor(key).topic_choices()

    def remove(self, key: str) -> bool:
        """Delete a saved monitor, returning whether its keyring cleanup succeeded."""
        with self.lock:
            monitor = self._monitor(key)
            self._save(exclude=key)
            del self.monitors[key]
            self.stopping.add(key)
        try:
            monitor.close()
            return (
                not monitor.profile.authenticated
                or self.credentials is None
                or self.credentials.remove(monitor.profile)
            )
        finally:
            with self.lock:
                self.stopping.remove(key)

    def close(self) -> None:
        """Close all monitors when the application lifespan ends."""
        with self.lock:
            monitors = tuple(self.monitors.values())
            self.monitors.clear()
        # Network workers can be blocked in independent connection attempts.
        with ThreadPoolExecutor(max_workers=MAX_BROKERS) as pool:
            list(pool.map(BrokerMonitor.close, monitors))
