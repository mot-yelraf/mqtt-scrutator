# MQTT Scrutator development

Work in this project only. The starting foundation revision is `513882b` from
the separate `pywebapp_foundation` checkout. Keep the `app` entry points and
`pwaf_foundation` package. Review foundation changes selectively before merging
them. Preserve its license and attribution.

- `app/profiler.py` composes the application and uses the inherited FastAPI and
  browser security infrastructure. Keep product logic under `app/`. Own worker
  lifetime through the application lifespan.
- `app/services/brokers.py` validates MQTT configuration and controls isolated
  network workers. Keep credentials out of responses, logs and persisted
  settings. Mutations require the foundation Origin and CSRF checks.
- `app/services/activity.py` keeps bounded per-broker data in memory. Distinguish
  received traffic, retained deliveries, and broker-reported counts. Treat
  Mosquitto log events as observations during a session.
- Use app-owned branding, dashboard templates, assets and language messages as
  extension points. Preserve framework keyboard behavior and render incoming
  MQTT values as text. The master icon is
  `pwaf_foundation/static/icons/pwaf.svg`. Regenerate after editing with
  `python scripts/generate_icons.py`.
- Default browser address is `http://127.0.0.1:8192`. Source launch is
  `python -m app`, and the optional desktop entry point is
  `python -m app.desktop`. Keep installation identity and existing saved
  settings stable.
- Use a project-local virtual environment and `requirements-dev.txt`.
  Run `python -m pytest -q -W error --cov`, `python -m ruff check .`, and
  `python scripts/playwright_verify.py` for applicable changes. Add
  `--live-mqtt` to exercise real isolated brokers when Mosquitto is installed.
  Distinguish simulated browser voice from native audio in verification notes.
- Update `pwaf_foundation.__version__` once per completed code changeset using
  `v0.<UTC year>.<UTC day of year>.<daily counter>`. Packaging reads that version.
