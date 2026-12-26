# MQTT Scrutator Phase 0

Build a day-to-day view of what authorized MQTT brokers are doing. Enter a
broker host or IP, port, and optional credentials. The app begins listening
and shows live activity without a command or log tail.

## Decisions

- Project directory `MQTT_Scrutator`, distribution `mqtt-scrutator`, and display name MQTT
  Scrutator. The installer keeps its existing stable ID. The foundation comes
  from `pywebapp_foundation` revision `513882b`.
- The default browser address is `127.0.0.1:8192`. Foundation browser and
  optional native launcher entry points compose the same app.
- Each monitor uses MQTT 3.1.1 over TCP with optional verified TLS. The traffic
  filter defaults to `#`. A separate `$SYS/#` subscription collects permitted
  telemetry. The profiler does not send application publications.
- Use observed live traffic, message gaps, summary previews, client and
  subscription counts, and recent optional Mosquitto log events. The first
  chart shows a 60-second delivered-message trend.
- Broker connections and observed data are session-only. The settings service
  persists display name and theme. English and Spanish follow browser settings.
  Voice announcements for broker connection loss and recovery are opt-in.
- Foundation attribution and GPLv3 terms are preserved.

## Limits and future decisions

Broker-specific management endpoints, MQTT over WebSocket, custom certificate
configuration, durable broker profiles, historical charts, and configurable
alert conditions are candidates for later phases. Current timing and previews
are limited to messages delivered to the profiler. Standard MQTT does not
expose a complete inventory of clients, publishers, or subscription filters
to a subscriber.

## Verification

- macOS browser runs passed at desktop, 390 px, and 320 px widths with live
  anonymous and password-authenticated Mosquitto instances. The browser
  verified topic filtering, retained delivery counting, client addresses,
  subscription events, and disconnect/reconnect announcements with simulated
  speech synthesis.
- An isolated TLS broker accepted the trusted certificate and rejected a
  hostname mismatch.
- The Python suite passed 216 tests with 96.47% combined branch coverage.
  Ruff, JavaScript syntax, live HTTP smoke, and the clean-copy foundation
  check passed.
- The macOS browser-only installer passed clean install, reinstall with saved
  data, and source-independent startup. Source and wheel artifacts built
  locally. Native webview playback and Windows/Linux installs remain unverified.
