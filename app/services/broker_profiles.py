"""Validate broker profiles and store their connection details without credentials."""

import hashlib
import ipaddress
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Annotated
from uuid import uuid4

import keyring
import tomlkit
from keyring.backend import KeyringBackend
from keyring.errors import KeyringError
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from tomlkit.exceptions import TOMLKitError

from pwaf_foundation.errors import DomainError

MAX_BROKERS = 12
HOSTNAME = re.compile(r"[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?")
SYSTEM_KEYRINGS = {
    "keyring.backends.macOS.Keyring",
    "keyring.backends.Windows.WinVaultKeyring",
    "keyring.backends.SecretService.Keyring",
}


def validate_filter(value: str) -> str:
    """Check wildcard placement and reserve system and shared subscriptions."""
    levels = value.split("/")
    if value.startswith("$") or "\0" in value or any(
        ("+" in level and level != "+") or
        ("#" in level and (level != "#" or index != len(levels) - 1))
        for index, level in enumerate(levels)
    ):
        raise ValueError("Enter a regular MQTT topic filter")
    return value


TopicFilter = Annotated[str, Field(min_length=1, max_length=512), AfterValidator(validate_filter)]
TopicKey = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
TopicLabel = Annotated[str, Field(min_length=1, max_length=321)]
BranchLabel = Annotated[str, Field(max_length=321)]
Username = Annotated[str, Field(min_length=1, max_length=512)]
Password = Annotated[SecretStr, Field(max_length=1024)]


class BrokerFilters(BaseModel):
    """Broker subscription and application traffic exclusions."""

    model_config = ConfigDict(extra="forbid", strict=True)
    topic_filter: TopicFilter = "#"
    excluded_topics: list[TopicFilter] = Field(default_factory=list, max_length=16)
    hidden_topics: dict[TopicKey, TopicLabel] = Field(default_factory=dict, max_length=1000)
    hidden_branches: dict[TopicKey, BranchLabel] = Field(default_factory=dict, max_length=1000)

    @field_validator("excluded_topics")
    @classmethod
    def unique_exclusions(cls, filters: list[str]) -> list[str]:
        """Keep exclusion order while omitting duplicate filters."""
        return list(dict.fromkeys(filters))


class BrokerConnection(BrokerFilters):
    """Connection information that can be saved in TOML."""

    host: str = Field(min_length=1, max_length=253)
    port: int = Field(default=1883, ge=1, le=65535)
    name: str = Field(default="", max_length=64)
    tls: bool = False

    @field_validator("host")
    @classmethod
    def valid_host(cls, value: str) -> str:
        """Accept a DNS name, an IPv4 address or an IPv6 address."""
        value = value.strip()
        address = value[1:-1] if value.startswith("[") and value.endswith("]") else value
        try:
            return str(ipaddress.ip_address(address))
        except ValueError:
            if any(not HOSTNAME.fullmatch(label) for label in value.removesuffix(".").split(".")):
                raise ValueError("Enter a hostname or IP address") from None
            return value.lower()


class BrokerCredentials(BaseModel):
    """Credentials for one monitor, separate from profile settings."""

    model_config = ConfigDict(extra="forbid", strict=True)
    username: Username = Field(repr=False)
    password: Password | None = Field(default=None, repr=False)


class BrokerInput(BrokerConnection):
    """Parameters for adding an anonymous or authenticated monitor."""

    username: Username | None = Field(default=None, repr=False)
    password: Password | None = Field(default=None, repr=False)

    @model_validator(mode="after")
    def valid_credentials(self) -> "BrokerInput":
        """A password can only be sent alongside a username."""
        if self.password is not None and self.username is None:
            raise ValueError("A password requires a username")
        return self

    def credentials(self) -> BrokerCredentials | None:
        """Provide credentials independently of persistable connection fields."""
        if self.username is None:
            return None
        return BrokerCredentials(username=self.username, password=self.password)


class BrokerProfile(BrokerConnection):
    """Stable saved identity and connection settings, with no secret fields."""

    id: str = Field(pattern=r"^[a-f0-9]{32}$")
    authenticated: bool = False

    @classmethod
    def from_input(cls, options: BrokerInput) -> "BrokerProfile":
        """Extract only persistable fields from an add request."""
        return cls(
            **options.model_dump(include=set(BrokerConnection.model_fields)),
            id=uuid4().hex,
            authenticated=options.username is not None,
        )

    @property
    def endpoint_filter(self) -> tuple[str, int, str]:
        """Identify equivalent subscriptions in the broker registry."""
        return self.host, self.port, self.topic_filter


class BrokerProfileDocument(BaseModel):
    """Validate the whole file before starting any saved connections."""

    model_config = ConfigDict(extra="forbid", strict=True)
    brokers: list[BrokerProfile] = Field(max_length=MAX_BROKERS)

    @model_validator(mode="after")
    def unique_brokers(self) -> "BrokerProfileDocument":
        """Reject profiles with duplicate persistent IDs or subscriptions."""
        if (len({profile.id for profile in self.brokers}) != len(self.brokers) or
                len({profile.endpoint_filter for profile in self.brokers}) != len(self.brokers)):
            raise ValueError("Saved broker identities and subscriptions must be unique")
        return self


class BrokerProfileStore:
    """Read and atomically replace the application-owned broker TOML file."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> list[BrokerProfile]:
        """Return saved profiles. Preserve invalid files for recovery."""
        try:
            content = self.path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return []
        except (OSError, UnicodeError):
            raise RuntimeError("Unable to read brokers.toml.") from None
        try:
            document = BrokerProfileDocument.model_validate(tomlkit.parse(content).unwrap())
        except (TOMLKitError, ValidationError):
            raise RuntimeError("Invalid broker profiles in brokers.toml.") from None
        return document.brokers

    def save(self, profiles: list[BrokerProfile]) -> None:
        """Commit a complete profile update before publishing it to the dashboard."""
        document = tomlkit.dumps({"brokers": [profile.model_dump() for profile in profiles]})
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.path.parent, prefix=".brokers-", delete=False,
            ) as stream:
                temporary = Path(stream.name)
                stream.write(document)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
        except (OSError, UnicodeError):
            raise DomainError("broker_save", "Broker profiles could not be saved.", 500) from None
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)


class BrokerCredentialStore:
    """Use supported OS keyrings for secrets without a file-based fallback."""

    def __init__(self, directory: Path) -> None:
        namespace = hashlib.sha256(os.fsencode(directory)).hexdigest()[:16]
        # Preserve access to credentials saved before the rebrand.
        self.service = f"MQTT Profiler ({namespace})"

    @staticmethod
    def _keyring() -> KeyringBackend:
        backend = keyring.get_keyring()
        kind = type(backend)
        if f"{kind.__module__}.{kind.__qualname__}" not in SYSTEM_KEYRINGS:
            raise KeyringError("System credential store is unavailable")
        return backend

    @staticmethod
    def _account(profile: BrokerProfile) -> str:
        # Changing an endpoint in TOML cannot redirect an existing credential.
        endpoint = json.dumps([profile.host, profile.port, profile.tls]).encode()
        return f"{profile.id}:{hashlib.sha256(endpoint).hexdigest()[:16]}"

    def load(self, profile: BrokerProfile) -> BrokerCredentials | None:
        """Read credentials, leaving the monitor idle if the keyring is unavailable."""
        try:
            secret = self._keyring().get_password(self.service, self._account(profile))
            return BrokerCredentials.model_validate_json(secret) if secret is not None else None
        except (KeyringError, OSError, ValidationError):
            return None

    def save(self, profile: BrokerProfile, credentials: BrokerCredentials) -> bool:
        """Save both credential fields together in one keyring entry."""
        password = credentials.password
        secret = json.dumps({
            "username": credentials.username,
            "password": password.get_secret_value() if password is not None else None,
        })
        try:
            self._keyring().set_password(self.service, self._account(profile), secret)
        except (KeyringError, OSError):
            return False
        return True

    def remove(self, profile: BrokerProfile) -> bool:
        """Remove a credential if present, reporting a locked or unavailable keyring."""
        try:
            backend, account = self._keyring(), self._account(profile)
            if backend.get_password(self.service, account) is not None:
                backend.delete_password(self.service, account)
        except (KeyringError, OSError):
            return False
        return True
