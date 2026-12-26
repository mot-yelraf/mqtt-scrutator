"""Compose the MQTT Scrutator UI and its broker-monitoring routes."""

import asyncio
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, FastAPI, Query, Request
from pydantic import Field, field_validator

from app.app import create_app
from app.languages import localization
from app.services.broker_profiles import (
    BrokerCredentials,
    BrokerCredentialStore,
    BrokerFilters,
    BrokerInput,
    BrokerProfileStore,
)
from app.services.brokers import (
    BrokerDetail,
    BrokerInfo,
    BrokerRegistry,
    BrokerSummary,
    MonitorAction,
    TopicChoices,
)
from pwaf_foundation.config import RuntimeConfig
from pwaf_foundation.errors import ERROR_RESPONSES
from pwaf_foundation.settings import FoundationSettings
from pwaf_foundation.ui import SettingsPane, UIConfig

router = APIRouter(prefix="/api/brokers", responses=ERROR_RESPONSES)
APP_NAME = "MQTT Scrutator"


class ProfilerSettings(FoundationSettings):
    """Defaults for this application's foundation settings."""

    app_name: str = Field(default=APP_NAME, min_length=1, max_length=100)
    theme: Literal["light", "dark"] = "dark"
    voice_condition: Literal["disconnect and reconnect", "disconnect", "reconnect"] = Field(
        default="disconnect and reconnect", title="Condition",
    )
    voice_action: Literal["off", "speak"] = Field(default="off", title="Action")

    @field_validator("app_name")
    @classmethod
    def update_previous_default(cls, value: str) -> str:
        """Apply the new brand to settings saved with the former default."""
        return APP_NAME if value == "MQTT Profiler" else value


def profiler_config() -> RuntimeConfig:
    """Use the profiler's own default port while honoring foundation overrides."""
    return RuntimeConfig.from_env({"PWAF_HTTP_PORT": "8192", **os.environ})


def create_profiler_app(config: RuntimeConfig | None = None) -> FastAPI:
    """Create the browser or desktop profiler and own its monitor lifecycle."""
    config = config or profiler_config()
    if config.mode == "lan" and config.lan_auth != "proxy":
        raise ValueError("MQTT Scrutator LAN access requires PWAF_LAN_AUTH=proxy")
    here = Path(__file__).parent
    application = create_app(
        config, settings_schema=ProfilerSettings, routers=(router,), interactive_docs=False,
        ui=UIConfig(
            template_dir=here / "templates", static_dir=here / "static",
            localization=localization, speech_enabled=True,
            settings_panes=(SettingsPane(
                "voice", "Voice announcements", ("voice_condition", "voice_action"),
            ),),
        ),
    )
    application.title = APP_NAME
    foundation_lifespan = application.router.lifespan_context

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with foundation_lifespan(app):
            data_dir = app.state.config.data_dir
            registry = app.state.brokers = BrokerRegistry(
                BrokerProfileStore(data_dir / "brokers.toml"), BrokerCredentialStore(data_dir),
            )
            try:
                await asyncio.to_thread(registry.restore)
                yield
            finally:
                await asyncio.to_thread(registry.close)

    application.router.lifespan_context = lifespan
    return application


@router.get("", response_model=list[BrokerSummary])
def broker_list(request: Request) -> list[dict]:
    """Read each monitor's live counters, connection state and rolling trend."""
    return request.app.state.brokers.snapshots()


@router.post("", status_code=201, response_model=BrokerInfo)
def add_broker(request: Request, options: BrokerInput) -> dict:
    """Start monitoring a broker without waiting for the initial MQTT connection."""
    return request.app.state.brokers.add(options)


@router.get("/{key}", response_model=BrokerDetail)
def broker_detail(
    request: Request, key: str, q: str = Query("", max_length=320),
    topic: str | None = Query(None, pattern=r"^[0-9a-f]{64}$"),
) -> dict:
    """Return recent matching topics and any observed client and subscription events."""
    return request.app.state.brokers.detail(key, q, topic)


@router.put("/{key}/filters", response_model=BrokerInfo)
def set_broker_filters(request: Request, key: str, options: BrokerFilters) -> dict:
    """Update the topic subscription and exclusions of an existing monitor."""
    return request.app.state.brokers.set_filters(key, options)


@router.get("/{key}/topic-choices", response_model=TopicChoices)
def broker_topic_choices(request: Request, key: str) -> dict:
    """Read the discovered and saved topic choices for the filter editor."""
    return request.app.state.brokers.topic_choices(key)


@router.post("/{key}/monitoring/{action}", response_model=BrokerInfo)
def control_monitor(request: Request, key: str, action: MonitorAction) -> dict:
    """Control traffic collection for one broker."""
    return request.app.state.brokers.control(key, action)


@router.post("/{key}/credentials", response_model=BrokerInfo)
def connect_saved_broker(request: Request, key: str, credentials: BrokerCredentials) -> dict:
    """Connect a saved profile that needs credentials."""
    return request.app.state.brokers.set_credentials(key, credentials)


@router.delete("/{key}")
def remove_broker(request: Request, key: str) -> dict[str, bool]:
    """Remove the saved profile, credentials, and live connection."""
    cleaned = request.app.state.brokers.remove(key)
    return {"removed": True, "credentials_removed": cleaned}
