# MQTT Scrutator

A live dashboard for one or more MQTT brokers. Point it at a broker and see which
topics are active, how often messages arrive, and what the latest payloads look
like. Broker telemetry adds client and subscription counts when available.

## Run locally

Requires Python 3.10 or newer. MQTT Scrutator connects through Eclipse Paho, so
the machine running the app only needs the Python dependencies.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m app
```

Open [MQTT Scrutator](http://127.0.0.1:8192/) and choose **Add broker**. Use the
broker's hostname or IP as seen from the Scrutator server, its MQTT port, and
either anonymous access or a username and password. **Use TLS** verifies the
certificate against the Python runtime's default trust store and checks the
hostname. The form suggests port 1883 for TCP and 8883 for TLS. Set the
optional topic filter if you want narrower coverage than `#`.

On Windows, use `.venv\Scripts\python.exe`. For a native window, install
`requirements-desktop.txt` into the same environment and run
`python -m app.desktop`. The [foundation installer guide](docs/installation.md)
covers standalone installs and the `--browser-only` option. Use a dedicated
installation folder for MQTT Scrutator.

## Read the dashboard

- **Broker list** shows the status of up to 12 simultaneous monitors. Each has
  an independent subscription and summary. A connection failure is visible and
  retries automatically. Removing a broker ends monitoring and deletes its saved
  profile and its entry in the system credential store.
- **Filters** opens from the Brokers tile or by selecting the active broker
  again. Keep the MQTT topic filter at `#` to monitor all application
  topics. Under **Hide topics**, check observed topics to omit their deliveries
  from the topic list, counts, and chart. Check a top-level branch such as
  `sensors` to hide that topic and all its descendants, including topics that
  appear later. Expand a branch to select individual topics. Uncheck a saved
  topic, branch, or wildcard filter to restore its traffic. Changing filters
  starts a fresh traffic history. The connection and broker telemetry stay active.
- **Monitoring controls** are below Filters and Remove. Pause freezes traffic
  collection while the connection and telemetry stay active. Start resumes
  collection and leaves paused intervals blank in the chart. Restart clears
  the selected monitor's traffic history and starts collecting immediately.
- **Traffic** shows live delivered messages and payload bytes, topic counts,
  and retained deliveries. The 600-second chart uses five-second buckets. The
  headline rate averages up to two completed buckets. Missing samples are left
  blank. Traffic rates exclude retained deliveries and `$SYS` telemetry.
- **Topics** shows up to 60 matches from the 500 most recently delivered topic
  names per monitor. Search by name. Each row includes the typical live arrival
  gap, live and retained delivery counts, and the last-seen time. Select a row
  to inspect the latest payload, size, and delivered QoS. JSON is indented,
  text previews are capped at 16 KiB, and binary previews show up to 16 bytes
  in hexadecimal. Gap is a smoothed arrival interval
  and includes idle periods within the current connection. Topic entries can
  be evicted as new names arrive. Counters reflect what the monitor received
  under its filter and ACLs, including any MQTT redeliveries.
- **Broker telemetry** displays counts that the broker publishes through
  `$SYS/#`. These counts are broker-wide and can include the monitor's own
  connections and subscriptions. Compatible Mosquitto log topics add recent
  client IDs, peer addresses, and subscribe/unsubscribe events.
- **Settings → Voice announcements** lets you choose disconnect, reconnect, or
  both as the condition and Speak or Off as the action. The setting is saved
  for the application and defaults to Off. Speech plays in the viewing browser. The
  interface and announcements support English and Spanish using the browser's
  language settings. Playback depends on the browser's available voices.

## Mosquitto client discovery

A regular MQTT subscriber receives publications under its permitted filters.
Publisher IPs, client IDs, and other clients' complete subscription lists
aren't part of standard MQTT subscriber delivery. MQTT Scrutator can observe
client and filter changes as they happen when Mosquitto publishes compatible
logs. Clients already connected and their subscriptions may only appear after
they reconnect or change subscriptions. The observations are an event history.

On a Mosquitto instance you administer, the relevant broker configuration is:

```conf
sys_interval 10
connection_messages true
log_dest topic
log_type notice
log_type information
log_type subscribe
log_type unsubscribe
```

Keep any existing log destinations and levels you need. Give the monitoring
account read access to the application topics and to `$SYS/#` where appropriate.
The log topics can contain client IDs, addresses, and subscription filters.
Prefer limiting access to the monitoring account. Some ACL configurations
acknowledge a wildcard subscription while withholding individual topics, so
**Granted** only confirms the broker's subscription response. Consult the
[Mosquitto configuration manual](https://mosquitto.org/man/mosquitto-conf-5.html)
for your installed broker version.

## Runtime and access

Broker addresses, names, TLS options, and filters are saved in `data/brokers.toml`
and restored automatically on startup. The file contains no usernames or
passwords. Authenticated brokers use the account's macOS Keychain, Windows
Credential Locker, or Linux Secret Service. If the credential store is locked
or unavailable, credentials last for the current session and can be entered
again from the saved broker. Traffic summaries and discovery events live in
memory and clear when the application restarts. A browser reload keeps monitoring
running. Display name and theme preferences use the foundation's `settings.json`.

The web UI defaults to loopback on port 8192. Set `PWAF_HTTP_PORT` to change it
or `PWAF_DATA_DIR` to use a different data directory. LAN access requires the
[authenticated HTTPS proxy](docs/deployment.md). All authorized viewers of an
instance can see broker addresses, topic names and previews, and client
observations when available. Only operators can change settings or manage monitors.

Keep runtime data, proxy credentials, and unredacted dashboard screenshots or CLI
output private. Broker profiles contain network details such as hostnames and ports.
The browser and desktop launchers disable HTTP access logs.

The [OpenAPI schema](http://127.0.0.1:8192/openapi.json) is served locally.
The optional one-shot CLI uses the same monitor and prints JSON:

```sh
.venv/bin/python -m app.cli 127.0.0.1 --port 1883 --seconds 10
```

Pass `--username` to prompt for a password, `--tls` on a TLS listener, and
`--topic-filter` to narrow the subscription. The CLI returns exit status 1
when the broker connection or the traffic subscription is unavailable.

## Develop

`app/profiler.py` composes the foundation, `app/services/brokers.py` owns MQTT
connections, and `app/services/activity.py` defines aggregation and discovery.
The dashboard is in `app/templates/index.html` and `app/static/`. Add language
keys in `app/languages.py`. The [project brief](APP_BRIEF.md) records Phase 0
decisions and scope.

```sh
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest -q -W error
.venv/bin/python -m ruff check .
.venv/bin/python -m playwright install chromium
.venv/bin/python scripts/playwright_verify.py
```

Add `--live-mqtt` to the last command when Mosquitto and its CLI tools are on
your path. The live check starts isolated loopback brokers, publishes fixture
messages, and verifies the browser display. It does not use existing brokers or
credentials.
