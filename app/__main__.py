"""Start the local browser server.

Only this command configures root logging and launches Uvicorn. Imports are inert.
"""

import logging

import uvicorn

from app.profiler import create_profiler_app, profiler_config


def main() -> None:
    """Validate startup configuration and run one local server process."""
    try:
        config = profiler_config()
        application = create_profiler_app(config)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    logging.basicConfig(level=config.log_level, format="%(levelname)s %(name)s: %(message)s")
    uvicorn.run(
        application,
        host=config.host,
        port=config.port,
        log_level=config.log_level.lower(),
        proxy_headers=False,
        access_log=False,
        workers=1,
    )


if __name__ == "__main__":
    main()
