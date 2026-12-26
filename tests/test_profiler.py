"""Verify the profiler's summaries, browser contract and monitor lifecycle."""

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient
from keyring.errors import KeyringError
from pydantic import ValidationError

from app.profiler import create_profiler_app, profiler_config
from app.services import activity
from app.services.activity import Activity, preview
from app.services.broker_profiles import BrokerCredentialStore, BrokerProfile, BrokerProfileStore
from app.services.brokers import (
    CONNECTION_EVENT_LIMIT,
    BrokerFilters,
    BrokerInput,
    BrokerMonitor,
    BrokerRegistry,
)
from pwaf_foundation.config import RuntimeConfig
from pwaf_foundation.errors import DomainError

BASE = "http://127.0.0.1:8192"


def test_default_port_and_input(monkeypatch):
    monkeypatch.delenv("PWAF_HTTP_PORT", raising=False)
    assert profiler_config().port == 8192
    monkeypatch.setenv("PWAF_HTTP_PORT", "9082")
    assert profiler_config().port == 9082
    assert BrokerInput(host="[::1]").host == "::1"
    assert BrokerInput(host="Broker.Example").host == "broker.example"
    assert BrokerInput(host="Broker.Example", username="user", password="").password is not None
    for invalid in (
        {"host": "mqtt://test"}, {"host": "test:1"}, {"port": 0}, {"password": "secret"},
        {"topic_filter": "sensors/#/reading"}, {"topic_filter": "sensors/1+"},
        {"topic_filter": "$share/monitor/#"},
    ):
        with pytest.raises(ValidationError):
            BrokerInput.model_validate({"host": "test"} | invalid)


@pytest.mark.parametrize(
    ("saved_name", "expected_name"),
    [("MQTT Profiler", "MQTT Scrutator"), ("Custom dashboard", "Custom dashboard")],
)
def test_upgrade_display_name(tmp_path, saved_name, expected_name):
    (tmp_path / "settings.json").write_text(json.dumps({"app_name": saved_name, "theme": "light"}))
    config = RuntimeConfig(port=8192, data_dir=tmp_path)
    with TestClient(create_profiler_app(config), base_url=BASE) as client:
        settings = client.get("/api/settings").json()
        assert (settings["app_name"], settings["theme"]) == (expected_name, "light")
        assert f"<title>{expected_name}</title>" in client.get("/").text


def test_lan_broker_data_requires_authenticated_proxy(tmp_path):
    with pytest.raises(ValueError, match="PWAF_LAN_AUTH=proxy"):
        create_profiler_app(RuntimeConfig(
            mode="lan", port=8192, public_origin="http://scrutator.example:8192",
        ))
    token = tmp_path / "proxy-token"
    token.write_text("0" * 64)
    config = RuntimeConfig(
        mode="lan", lan_auth="proxy", public_origin="https://scrutator.example",
        proxy_token_file=token, lan_users=frozenset({"viewer"}), data_dir=tmp_path,
    )
    with TestClient(
        create_profiler_app(config), base_url=config.public_origin, client=("127.0.0.1", 123)
    ) as client:
        assert client.get("/api/brokers", headers={"X-PWAF-User": "viewer"}).status_code == 401
        headers = {"X-PWAF-User": "viewer", "X-PWAF-Proxy-Token": "0" * 64}
        assert client.get("/api/brokers", headers=headers).json() == []
        response = client.post("/api/brokers", headers=headers, json={"host": "test"})
        assert response.status_code == 403


def test_activity_is_bounded_and_retained_is_separate(monkeypatch):
    ticks = [100]
    monkeypatch.setattr(activity, "monotonic", lambda: ticks[0])
    monkeypatch.setattr(activity, "TOPIC_LIMIT", 2)
    data = Activity()
    data.begin()
    data.record("sensors/temp", b"20", 0, True, "profiler")
    data.record("sensors/temp", b"23", 1, False, "profiler")
    ticks[0] += 5
    data.record("sensors/temp", b"24", 1, False, "profiler")
    data.record("$SYS/broker/clients/connected", b"3", 0, True, "profiler")
    ticks[0] += 5
    summary = data.summary(True)
    assert summary["messages"] == 2 and summary["retained"] == 1
    assert summary["payload_bytes"] == 4 and summary["topic_count"] == 1
    assert summary["rate"] == .2 and summary["trend"][-3:] == [None, 1, 1]
    assert len(summary["trend"]) * summary["bucket_seconds"] == 600
    assert summary["metrics"]["connected_clients"]["value"] == 3
    assert data.detail("TEMP")["topics"][0]["interval"] == 5
    assert all(value is None for value in data.summary(False)["trend"])
    data.begin()
    data.record("sensors/temp", b"25", 1, False, "profiler")
    assert data.detail("")["topics"][0]["interval"] is None
    data.record("sensors/binary", b"\x00x", 0, False, "profiler")
    assert data.detail("binary")["topics"][0]["kind"] == "binary"
    data.record("sensors/long" + "x" * 400, b"", 0, False, "profiler")
    assert data.detail("temp")["matches"] == 0
    assert data.summary(True)["evictions"] == 1
    assert preview(("a" * 159 + "é").encode()) == ("text", "a" * 159 + "…")


def test_selected_payload_is_bounded_and_uses_exact_topic_identity():
    data = Activity()
    stem = "sensor/" + "x" * 320
    data.record(stem + "/1", b'{"nested":{"label":"two  spaces"}}', 1, True, "profiler")
    data.record(stem + "/2", ("a" * (activity.PAYLOAD_LIMIT - 1) + "é").encode(),
                0, False, "profiler")
    topics = data.detail("")
    latest, first = topics["topics"]
    assert latest["name"] == first["name"] and latest["key"] != first["key"]
    assert topics["selected_payload"] is None
    selected = data.detail("no match", selected_topic=first["key"])
    assert selected["topics"] == []
    assert selected["selected_payload"]["value"] == '{"nested":{"label":"two  spaces"}}'
    payload = data.detail("", selected_topic=latest["key"])["selected_payload"]
    assert payload["value"] == "a" * (activity.PAYLOAD_LIMIT - 1)
    assert payload["truncated"] and payload["last_bytes"] == activity.PAYLOAD_LIMIT + 1
    data.record(stem + "/2", b"\x00" * 20, 0, False, "profiler")
    payload = data.detail("", selected_topic=latest["key"])["selected_payload"]
    assert payload["kind"] == "binary" and payload["truncated"]
    assert payload["value"] == " ".join(["00"] * 16)
    data.reset_traffic()
    assert data.detail("", selected_topic=latest["key"])["selected_payload"] is None


def test_mosquitto_log_observations():
    data = Activity()
    events = (
        ("N", "100: New client connected from ::1:35001 as device-a (p4, c1, k60)."),
        ("N", "101: New client connected from 127.0.0.1 as profiler (c1, k60)."),
        ("M/subscribe", "102: device-a 1 rooms/+/temp"),
        ("M/subscribe", "102: profiler 1 #"),
        ("M/unsubscribe", "103: device-a rooms/+/temp"),
        ("N", "104: Client device-a [::1:35001] disconnected."),
    )
    for suffix, line in events:
        data.record("$SYS/broker/log/" + suffix, line.encode(), 0, False, "profiler")
    view = data.detail("")
    assert len(view["clients"]) == 1
    assert view["clients"][0]["address"] == "::1:35001"
    assert view["clients"][0]["event"] == "Disconnected"
    assert [entry["event"] for entry in view["subscription_events"]] == [
        "Unsubscribed", "Subscribed",
    ]
    assert view["subscription_events"][0]["filter"] == "rooms/+/temp"


def test_client_ids_with_same_display_prefix_keep_distinct_observations():
    data = Activity()
    first, second = ("a" * 160 + suffix for suffix in ("1", "2"))
    for client_id, address in ((first, "192.0.2.1"), (second, "192.0.2.2")):
        data.record(
            "$SYS/broker/log/N",
            f"New client connected from {address} as {client_id} (p4, c1, k60).".encode(),
            0, False, "profiler",
        )
    data.record("$SYS/broker/log/N", f"Client {first} disconnected.".encode(), 0, False, "profiler")
    assert [(entry["address"], entry["event"]) for entry in data.detail("")["clients"]] == [
        ("192.0.2.1", "Disconnected"), ("192.0.2.2", "Connected"),
    ]


def test_gap_requires_two_live_deliveries_on_current_connection(monkeypatch):
    ticks = [100]
    monkeypatch.setattr(activity, "monotonic", lambda: ticks[0])
    data = Activity()
    data.begin()
    data.record("sensor", b"first", 0, False, "profiler")
    ticks[0] += 2
    data.record("sensor", b"second", 0, False, "profiler")
    assert data.detail("")["topics"][0]["interval"] == 2
    assert data.detail("", live=False)["topics"][0]["interval"] is None

    data.begin()
    assert data.detail("")["topics"][0]["interval"] is None
    data.record("sensor", b"retained", 0, True, "profiler")
    assert data.detail("")["topics"][0]["interval"] is None
    data.record("sensor", b"first", 0, False, "profiler")
    assert data.detail("")["topics"][0]["interval"] is None
    ticks[0] += 5
    data.record("sensor", b"second", 0, False, "profiler")
    assert data.detail("")["topics"][0]["interval"] == 5


def test_monitor_suback_outage_and_retry():
    monitor = BrokerMonitor(BrokerInput(host="localhost"))
    client = Mock()
    client.subscribe.side_effect = [(0, 1), (0, 2), (0, 3), (0, 4)]
    accepted = [SimpleNamespace(is_failure=False)]
    denied = [SimpleNamespace(is_failure=True)]
    monitor._connected(client, None, None, accepted[0], None)
    monitor._subscribed(client, None, 1, accepted, None)
    monitor._subscribed(client, None, 2, denied, None)
    assert monitor.snapshot()["traffic"] == "Granted"
    assert monitor.snapshot()["system"] == "Denied"
    monitor._disconnected(client, None, None, None, None)
    assert monitor.snapshot()["event"] == "Broker disconnected"
    monitor._connected(client, None, None, accepted[0], None)
    assert monitor.snapshot()["event"] == "Broker reconnected"
    assert monitor.snapshot()["system"] == "Pending"
    assert monitor.snapshot()["event_number"] == 2
    assert monitor.snapshot()["connection_events"] == [
        {"number": 1, "event": "Broker disconnected"},
        {"number": 2, "event": "Broker reconnected"},
    ]


def test_connection_history_is_bounded_and_keeps_sequence():
    monitor = BrokerMonitor(BrokerInput(host="localhost"))
    client = Mock()
    client.subscribe.return_value = (0, 1)
    accepted = SimpleNamespace(is_failure=False)
    monitor._connected(client, None, None, accepted, None)
    for _ in range(CONNECTION_EVENT_LIMIT):
        monitor._disconnected(client, None, None, None, None)
        monitor._connected(client, None, None, accepted, None)
    history = monitor.snapshot()["connection_events"]
    assert [event["number"] for event in history] == list(
        range(CONNECTION_EVENT_LIMIT + 1, CONNECTION_EVENT_LIMIT * 2 + 1)
    )


def test_monitor_pause_preserves_traffic_and_restart_clears_it(monkeypatch):
    ticks = [100]
    monkeypatch.setattr(activity, "monotonic", lambda: ticks[0])
    monkeypatch.setattr("app.services.brokers.monotonic", lambda: ticks[0])
    monitor = BrokerMonitor(BrokerInput(host="localhost"))
    monitor.traffic = "Granted"
    monitor.activity.begin()
    message = SimpleNamespace(topic="home/temp", payload=b"23", qos=0, retain=False)
    monitor._message(None, None, message)
    ticks[0] = 110
    assert monitor.control("pause")["paused"] is True
    frozen = monitor.snapshot()["trend"]
    ticks[0] = 125
    monitor._message(None, None, message)
    telemetry = SimpleNamespace(
        topic="$SYS/broker/clients/connected", payload=b"3", qos=0, retain=True,
    )
    monitor._message(None, None, telemetry)
    paused = monitor.snapshot()
    assert paused["messages"] == 1 and paused["trend"] == frozen
    assert paused["metrics"]["connected_clients"]["value"] == 3
    assert monitor.control("start")["paused"] is False
    assert monitor.snapshot()["trend"][-5:] == [1, 0, None, None, None]
    monitor._message(None, None, message)
    assert monitor.snapshot()["messages"] == 2
    monitor.control("pause")
    assert monitor.control("restart")["paused"] is False
    reset = monitor.snapshot("")
    assert reset["id"] == monitor.id and reset["messages"] == 0 and reset["topics"] == []
    assert reset["metrics"]["connected_clients"]["value"] == 3


def test_monitor_replaces_traffic_subscription_and_keeps_system_events(monkeypatch):
    monitor = BrokerMonitor(BrokerInput(host="localhost"))
    client = Mock()
    client.subscribe.side_effect = [(0, 1), (0, 2), (0, 3), (0, 4)]
    monkeypatch.setattr(monitor, "client", client)
    accepted = SimpleNamespace(is_failure=False)

    def deliver(topic, payload=b"x", retained=False):
        monitor._message(
            client, None, SimpleNamespace(topic=topic, payload=payload, qos=0, retain=retained)
        )

    monitor._connected(client, None, None, accepted, None)
    monitor._subscribed(client, None, 1, [accepted], None)
    monitor._subscribed(client, None, 2, [accepted], None)
    deliver("old/topic")
    deliver("$SYS/broker/clients/connected", b"3")
    monitor.set_filters(BrokerFilters(topic_filter="sensors/#"))
    filters = BrokerFilters(
        topic_filter="sensors/+/#",
        excluded_topics=["sensors/+/availability", "sensors/+/status/heartbeat"],
    )
    result = monitor.set_filters(filters)
    assert result["id"] == monitor.id and result["state"] == "Connected"
    client.unsubscribe.assert_called_with("sensors/#")
    client.subscribe.assert_called_with("sensors/+/#", qos=2)
    monitor._subscribed(client, None, 3, [accepted], None)
    assert monitor.snapshot()["traffic"] == "Pending"
    monitor._subscribed(client, None, 4, [accepted], None)
    deliver("old/topic")
    deliver("sensors/device/availability", retained=True)
    deliver("sensors/device/status/heartbeat")
    deliver("sensors/device/data")
    snapshot = monitor.snapshot("")
    assert snapshot["traffic"] == "Granted" and snapshot["system"] == "Granted"
    assert snapshot["metrics"]["connected_clients"]["value"] == 3
    assert snapshot["messages"] == 1 and snapshot["retained"] == 0
    assert [topic["name"] for topic in snapshot["topics"]] == ["sensors/device/data"]

    monitor.set_filters(filters)
    assert monitor.snapshot()["messages"] == 1
    monitor.set_filters(BrokerFilters(topic_filter="sensors/+/#"))
    assert monitor.snapshot()["messages"] == 0
    assert client.subscribe.call_count == 4
    client.disconnect.assert_not_called()


def test_hidden_topics_preserve_exact_identity_for_clipped_names():
    monitor = BrokerMonitor(BrokerInput(host="localhost"))
    common = "device/" + "a" * 330
    first, second = common + "/one", common + "/two"

    def deliver(topic):
        monitor._message(None, None, SimpleNamespace(
            topic=topic, payload=b"x", qos=0, retain=False,
        ))

    deliver(first)
    deliver(second)
    choices = monitor.topic_choices()["topics"]
    assert choices[0]["name"] == choices[1]["name"]
    assert choices[0]["key"] != choices[1]["key"]
    monitor.set_filters(BrokerFilters(
        hidden_topics={choices[0]["key"]: choices[0]["name"]},
    ))
    deliver(first)
    deliver(second)
    assert monitor.snapshot()["messages"] == 1
    assert len(monitor.topic_choices()["topics"]) == 2


def test_registry_reserves_worker_slot_until_close_finishes(monkeypatch):
    monkeypatch.setattr("app.services.brokers.MAX_BROKERS", 1)
    monkeypatch.setattr(BrokerMonitor, "start", lambda _: None)
    stopping, release = Event(), Event()

    def close_monitor(_):
        stopping.set()
        assert release.wait(timeout=3)

    monkeypatch.setattr(BrokerMonitor, "close", close_monitor)
    registry = BrokerRegistry()
    first = registry.add(BrokerInput(host="first"))
    with ThreadPoolExecutor(max_workers=1) as pool:
        removal = pool.submit(registry.remove, first["id"])
        try:
            assert stopping.wait(timeout=3)
            assert registry.snapshots() == []
            with pytest.raises(DomainError) as error:
                registry.add(BrokerInput(host="second"))
            assert error.value.code == "broker_limit"
        finally:
            release.set()
        removal.result(timeout=3)
    assert registry.add(BrokerInput(host="second"))["host"] == "second"
    registry.close()


def test_browser_contract_credentials_and_cleanup(tmp_path, monkeypatch):
    started, closed = [], []
    monkeypatch.setattr(BrokerMonitor, "start", lambda monitor: started.append(monitor.id))
    monkeypatch.setattr(BrokerMonitor, "close", lambda monitor: closed.append(monitor.id))
    monkeypatch.setattr("app.services.broker_profiles.keyring.get_keyring", lambda: object())
    app = create_profiler_app(RuntimeConfig(port=8192, data_dir=tmp_path))
    with TestClient(app, base_url=BASE) as client:
        assert client.get("/healthz").json()["status"] == "ready"
        page = client.get("/", headers={"Accept-Language": "es-MX"})
        assert page.headers["content-language"] == "es"
        assert "Agregar servidor" in page.text and "MQTT Scrutator" in page.text
        assert client.get("/openapi.json").json()["info"]["title"] == "MQTT Scrutator"
        assert client.get("/docs").status_code == client.get("/redoc").status_code == 404
        manifest = client.get("/static/foundation/manifest.webmanifest").json()
        assert (manifest["name"], manifest["id"]) == ("MQTT Scrutator", "/mqtt-profiler")
        assert client.get("/api/brokers").json() == []
        token = client.get("/api/csrf").json()["csrf_token"]
        headers = {"Origin": BASE, "X-CSRF-Token": token}
        options = {"host": "broker", "username": "private-user", "password": "private-pass"}
        assert client.post("/api/brokers", json=options).status_code == 403
        one = client.post("/api/brokers", json=options, headers=headers)
        assert one.status_code == 201
        assert "private" not in one.text
        key = one.json()["id"]
        assert client.post("/api/brokers", json=options, headers=headers).status_code == 409
        second = client.post("/api/brokers", json={"host": "other"}, headers=headers)
        assert second.status_code == 201
        assert "private" not in client.get("/api/brokers").text
        assert client.get(f"/api/brokers/{key}").json()["topics"] == []
        control_url = f"/api/brokers/{key}/monitoring"
        assert client.post(f"{control_url}/pause").status_code == 403
        assert client.post(f"{control_url}/pause", headers=headers).json()["paused"] is True
        assert client.post(f"{control_url}/start", headers=headers).json()["paused"] is False
        filters_url = f"/api/brokers/{key}/filters"
        filters = {"topic_filter": "sensors/#", "excluded_topics": ["sensors/+/availability"]}
        assert client.put(filters_url, json=filters).status_code == 403
        for invalid_filters in (
            {"excluded_topics": ["sensors/#/bad"]},
            {"excluded_topics": ["#"] * 17},
            {"password": "private-pass"},
        ):
            invalid = client.put(filters_url, headers=headers, json=invalid_filters)
            assert invalid.status_code == 422 and "private-pass" not in invalid.text
        updated = client.put(filters_url, headers=headers, json=filters)
        assert updated.status_code == 200 and "private" not in updated.text
        assert updated.json()["id"] == key
        assert updated.json()["excluded_topics"] == filters["excluded_topics"]
        assert client.get(f"/api/brokers/{key}").json()["topic_filter"] == "sensors/#"
        duplicate = client.post(
            "/api/brokers", headers=headers, json={"host": "broker", "topic_filter": "#"}
        )
        assert duplicate.status_code == 201
        conflict = client.put(filters_url, headers=headers, json={"topic_filter": "#"})
        assert conflict.status_code == 409
        invalid = client.post("/api/brokers", headers=headers, json={"password": "private-pass"})
        assert invalid.status_code == 422 and "private-pass" not in invalid.text
        assert client.delete(f"/api/brokers/{key}", headers=headers).status_code == 200
        assert client.get(f"/api/brokers/{key}").status_code == 404
        assert closed == [key]
    assert closed == started
    assert all("private" not in value.read_text()
               for value in tmp_path.glob("*.json"))
    with TestClient(app, base_url=BASE) as restarted:
        assert [broker["host"] for broker in restarted.get("/api/brokers").json()] == [
            "other", "broker",
        ]


def test_saved_profile_restores_and_removes_credentials(tmp_path, monkeypatch):
    keyring = {}
    backend = SimpleNamespace(
        set_password=lambda service, account, password: keyring.__setitem__(
            (service, account), password,
        ),
        get_password=lambda service, account: keyring.get((service, account)),
        delete_password=lambda service, account: keyring.pop((service, account)),
    )
    monkeypatch.setattr(BrokerCredentialStore, "_keyring", staticmethod(lambda: backend))
    starts = []

    def start(monitor):
        starts.append((monitor.id, monitor.client._username, monitor.client._password))

    monkeypatch.setattr(BrokerMonitor, "start", start)
    app = create_profiler_app(RuntimeConfig(port=8192, data_dir=tmp_path))
    with TestClient(app, base_url=BASE) as client:
        headers = {"Origin": BASE, "X-CSRF-Token": client.get("/api/csrf").json()["csrf_token"]}
        result = client.post("/api/brokers", headers=headers, json={
            "host": "Example.COM", "name": 'Office "sensor"\nα', "port": 8883, "tls": True,
            "username": "fixture-user", "password": "fixture-password",
        })
        assert result.status_code == 201
        saved = result.json()
        assert saved["credentials_saved"] is True
        key = saved["id"]
        hidden_topics = {"a" * 64: "sensors/sensor/availability"}
        hidden_branches = {"b" * 64: "homeassistant"}
        result = client.put(f"/api/brokers/{key}/filters", headers=headers, json={
            "topic_filter": "sensors/#", "excluded_topics": ["sensors/+/status/heartbeat"],
            "hidden_topics": hidden_topics, "hidden_branches": hidden_branches,
        })
        assert result.status_code == 200
        assert "fixture-" not in result.text
        assert len(keyring) == 1
        saved_profile = BrokerProfileStore(tmp_path / "brokers.toml").load()[0]
        assert saved_profile.id == key and saved_profile.authenticated is True
        assert saved_profile.host == "example.com"
        assert saved_profile.name == 'Office "sensor"\nα'
        assert saved_profile.port == 8883 and saved_profile.tls
        assert "fixture-" not in (tmp_path / "brokers.toml").read_text()
        vault = BrokerCredentialStore(tmp_path)
        assert vault.load(saved_profile.model_copy(update={"host": "different.example"})) is None
    with TestClient(app, base_url=BASE) as client:
        profile = client.get("/api/brokers").json()[0]
        assert profile["id"] == key and profile["credentials_saved"] is True
        assert profile["topic_filter"] == "sensors/#"
        assert profile["excluded_topics"] == ["sensors/+/status/heartbeat"]
        choices = client.get(f"/api/brokers/{key}/topic-choices").json()
        assert choices["hidden_topics"] == hidden_topics
        assert choices["hidden_branches"] == hidden_branches
        assert choices["branches"]["b" * 64] == "homeassistant"
        assert choices["topics"][0]["name"] == "sensors/sensor/availability"
        assert starts == [(key, b"fixture-user", b"fixture-password")] * 2
        headers = {"Origin": BASE, "X-CSRF-Token": client.get("/api/csrf").json()["csrf_token"]}
        assert client.delete(f"/api/brokers/{key}", headers=headers).json() == {
            "removed": True, "credentials_removed": True,
        }
        assert not keyring
    with TestClient(app, base_url=BASE) as client:
        assert client.get("/api/brokers").json() == []


def test_unavailable_keyring_keeps_saved_profile_waiting_for_credentials(tmp_path, monkeypatch):
    def unavailable():
        raise KeyringError("locked")

    monkeypatch.setattr(BrokerCredentialStore, "_keyring", staticmethod(unavailable))
    path = tmp_path / "brokers.toml"
    profile = BrokerProfile.from_input(BrokerInput(host="offline", username="fixture"))
    BrokerProfileStore(path).save([profile])
    starts = []
    monkeypatch.setattr(BrokerMonitor, "start", lambda monitor: starts.append(monitor.id))
    app = create_profiler_app(RuntimeConfig(port=8192, data_dir=tmp_path))
    with TestClient(app, base_url=BASE) as client:
        key = profile.id
        broker = client.get(f"/api/brokers/{key}").json()
        assert broker["state"] == "Credentials required" and broker["needs_credentials"] is True
        assert starts == []
        url = f"/api/brokers/{key}/credentials"
        credentials = {"username": "fixture", "password": "private-pass"}
        assert client.post(url, json=credentials).status_code == 403
        headers = {"Origin": BASE, "X-CSRF-Token": client.get("/api/csrf").json()["csrf_token"]}
        result = client.post(url, headers=headers, json=credentials)
        assert result.status_code == 200 and "private-pass" not in result.text
        assert result.json()["credentials_saved"] is False
        assert result.json()["needs_credentials"] is False
        assert starts == [key]
        assert client.post(url, headers=headers, json=credentials).status_code == 409
        assert client.delete(f"/api/brokers/{key}", headers=headers).json() == {
            "removed": True, "credentials_removed": False,
        }
        assert BrokerProfileStore(path).load() == []


def test_failed_profile_write_leaves_existing_monitor_unchanged(tmp_path, monkeypatch):
    monkeypatch.setattr(BrokerMonitor, "start", lambda _: None)
    store = BrokerProfileStore(tmp_path / "brokers.toml")
    registry = BrokerRegistry(store)
    broker = registry.add(BrokerInput(host="saved"))
    key = broker["id"]
    original = store.path.read_bytes()

    def fail(*_):
        raise PermissionError

    monkeypatch.setattr("app.services.broker_profiles.os.replace", fail)
    with pytest.raises(DomainError, match="could not be saved"):
        registry.set_filters(key, BrokerFilters(topic_filter="changed/#"))
    with pytest.raises(DomainError, match="could not be saved"):
        registry.remove(key)
    with pytest.raises(DomainError, match="could not be saved"):
        registry.add(BrokerInput(host="unsaved"))
    assert [item["id"] for item in registry.snapshots()] == [key]
    assert registry.detail(key, "")["topic_filter"] == "#"
    assert store.path.read_bytes() == original
    assert list(tmp_path.iterdir()) == [store.path]
    registry.close()


def test_cli_uses_shared_monitor_and_prompts_for_password(monkeypatch, capsys):
    from app import cli

    def start(monitor):
        assert monitor.client._username == b"fixture"
        assert monitor.client._password == b"fixture-pass"
        monitor.state = "Connected"
        monitor.traffic = "Granted"

    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt: "fixture-pass")
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(BrokerMonitor, "start", start)
    cli.main(["127.0.0.1", "--username", "fixture", "--seconds", "1"])
    output = capsys.readouterr().out
    assert "fixture" not in output
    assert json.loads(output)["state"] == "Connected"

    monkeypatch.setattr(BrokerMonitor, "start", lambda monitor: None)
    with pytest.raises(SystemExit) as stopped:
        cli.main(["127.0.0.1", "--seconds", "1"])
    assert stopped.value.code == 1

    with pytest.raises(SystemExit) as invalid:
        cli.main(["mqtt://invalid", "--seconds", "1"])
    assert invalid.value.code == 2


def test_retry_diagnostics_and_worker(monkeypatch):
    monitor = BrokerMonitor(BrokerInput(host="localhost", tls=True))
    client = Mock()
    client.loop_start.return_value = 0
    monkeypatch.setattr(monitor, "client", client)
    monitor.start()
    client.connect_async.assert_called_once_with("localhost", 1883, keepalive=20)
    monitor._connect_failed(client, None)
    assert monitor.snapshot()["state"] == "Retrying"
    assert monitor.snapshot()["status_message"].startswith("Could not reach the broker")
    reason = Mock(is_failure=True)
    reason.__str__ = lambda _: "Not authorized"
    monitor._connected(client, None, None, reason, None)
    assert monitor.snapshot()["status_message"] == "Broker rejected the credentials or access."
    monitor.close()
    client.disconnect.assert_called_once()
    client.loop_stop.assert_called_once()
