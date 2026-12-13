"""External integration-plugin contracts.

An integration manifest describes how an external service adapts the narrow
send and receive protocols of Alerts and the Inbox, plus identity, activation,
configuration schema/storage, and status.

Configuration models are the schema source of truth. The API serves
``model_json_schema()`` from the exact Pydantic class it uses to validate writes;
there is no handwritten schema copy for the frontend or documentation to drift
from.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import BaseModel

from alma.application.inbox_schema import InboundChannel
from alma.application.pdf_schema import PdfSource
from alma.config import activation_setting_key

logger = logging.getLogger(__name__)

PluginKind = Literal["integration"]
Capability = Literal["send", "receive", "pdf_source"]

SEND: Capability = "send"
RECEIVE: Capability = "receive"
#: Provides PDF candidates to the core paper-PDF feature (``pdf_schema``).
PDF_SOURCE: Capability = "pdf_source"

ConfigReader = Callable[[sqlite3.Connection | None], BaseModel]
ConfigWriter = Callable[[sqlite3.Connection | None, BaseModel], None]
StatusFactory = Callable[[sqlite3.Connection | None], dict[str, Any]]
InboundFactory = Callable[[], InboundChannel | None]
AlertSender = Callable[[list[dict[str, Any]], str], Awaitable[bool]]
ConnectionTester = Callable[[], Awaitable[dict[str, Any]]]
PdfSourceFactory = Callable[[], list[PdfSource]]


class PluginDisabledError(RuntimeError):
    """Something asked a switched-off plugin to act.

    Raised by the manifest itself, the way
    :func:`alma.core.network_policy.require_network_access` guards the network:
    the caller cannot forget the check, because there is no way to reach the
    transport except through the accessor that performs it.
    """

    def __init__(self, plugin_id: str, display_name: str = ""):
        self.plugin_id = plugin_id
        super().__init__(f"{display_name or plugin_id} is switched off in Settings")


@dataclass(frozen=True)
class PluginManifest:
    """One explicitly registered external integration."""

    id: str
    display_name: str
    version: str
    description: str
    kind: PluginKind
    capabilities: tuple[Capability, ...]
    config_model: type[BaseModel]
    read_config: ConfigReader
    write_config: ConfigWriter
    status_factory: StatusFactory
    docs_path: str
    inbound_factory: InboundFactory | None = None
    alert_sender: AlertSender | None = None
    connection_tester: ConnectionTester | None = None
    pdf_source_factory: PdfSourceFactory | None = None
    action_ids: tuple[str, ...] = field(default_factory=tuple)
    #: The real secrets in use. `config()` masks them, so a change in anything but
    #: the last four characters would otherwise look like the same value to
    #: `connection_status`, which keeps verdicts only for the value they tested.
    secret_values: Callable[[], tuple[str, ...]] | None = None
    #: What switching the plugin on sends, and to whom: shown under its
    #: switch in Settings, always visible. Empty for a plugin with no notice.
    notice: str = ""

    def can(self, capability: Capability) -> bool:
        return capability in self.capabilities

    def is_enabled(self) -> bool:
        """Read the explicit activation flag. Absent means OFF.

        Fresh settings get every flag from ``DEFAULT_SETTINGS``; existing
        profiles are upgraded by ``migrate_settings_schema`` before the API
        starts. Falling back to ``False`` rather than indexing
        ``DEFAULT_SETTINGS`` makes off-by-default a property of the code: a
        plugin whose key nobody has added yet is inert, not a ``KeyError``.
        Activation is never inferred from credentials.
        """
        from alma.config import DEFAULT_SETTINGS, get_setting

        key = activation_setting_key(self.id)
        value = get_setting(key, DEFAULT_SETTINGS.get(key, False))
        if not isinstance(value, bool):
            raise ValueError(f"{key} must be a boolean")
        return value

    def _require_enabled(self) -> None:
        """Refuse to act while switched off."""
        if not self.is_enabled():
            raise PluginDisabledError(self.id, self.display_name)

    def set_enabled(self, enabled: bool) -> None:
        from alma.config import update_settings

        update_settings({activation_setting_key(self.id): bool(enabled)})

    def status(self, db: sqlite3.Connection | None = None) -> dict[str, Any]:
        """Current non-secret status. Fail visibly in logs, never leak details.

        Deliberately NOT gated on activation: "set up, but switched off" is a
        state Settings, Health and the Alerts channel picker all have to be
        able to show. A ``status_factory`` is therefore held to a contract —
        **local, cheap, no side effects**: read settings and secrets, build no
        transport, open no socket, import no network library. Anything that
        probes the outside world belongs in ``connection_tester``.
        """
        try:
            return dict(self.status_factory(db))
        except Exception as exc:  # pragma: no cover - defensive boundary
            logger.warning("Plugin %s could not report status: %s", self.id, exc)
            return {
                "configured": False,
                "can_send": False,
                "can_receive": False,
                "can_fetch": False,
                "error": "status unavailable",
            }

    def config(self, db: sqlite3.Connection | None = None) -> dict[str, Any]:
        return self.read_config(db).model_dump(mode="json")

    def save_config(self, db: sqlite3.Connection | None, payload: dict[str, Any]) -> dict[str, Any]:
        validated = self.config_model.model_validate(payload)
        self.write_config(db, validated)
        return self.config(db)

    def config_schema(self) -> dict[str, Any]:
        return self.config_model.model_json_schema()

    def inbound_channel(self) -> InboundChannel | None:
        """The adapter that may poll for captures, or ``None``.

        Switched off is quiet absence, not a fault: no adapter is built and
        nothing is logged. A factory that RAISES is a different thing, and
        still leaves a warning behind.
        """
        if self.inbound_factory is None or not self.is_enabled():
            return None
        try:
            return self.inbound_factory()
        except Exception as exc:
            logger.warning("Plugin %s inbound adapter unavailable: %s", self.id, exc)
            return None

    def pdf_sources(self) -> list[PdfSource]:
        """This plugin's PDF sources, built from current config (never cached).

        Empty while the plugin is switched off: a PDF source is a thing that
        goes and fetches from the outside world, so it obeys the same gate as
        every other capability.
        """
        if self.pdf_source_factory is None or not self.is_enabled():
            return []
        try:
            return list(self.pdf_source_factory())
        except Exception as exc:
            logger.warning("Plugin %s PDF sources unavailable: %s", self.id, exc)
            return []

    def can_deliver_alerts(self) -> bool:
        """This plugin is switched on and able to post an alert right now."""
        return (
            self.alert_sender is not None
            and self.is_enabled()
            and bool(self.status().get("can_send"))
        )

    async def send_alert(self, papers: list[dict[str, Any]], alert_name: str) -> bool:
        """Deliver one digest. Raises :class:`PluginDisabledError` when off."""
        self._require_enabled()
        if self.alert_sender is None:
            raise ValueError(f"Plugin '{self.id}' cannot send alerts")
        return await self.alert_sender(papers, alert_name)

    def has_connection_test(self) -> bool:
        return self.connection_tester is not None

    async def test_connection(self) -> dict[str, Any]:
        """Run the plugin's own connectivity check — the one path that probes.

        Gated here rather than in the route, because this is the only method
        that deliberately reaches the real service: while it was ungated, a
        switched-off Slack posted a real message, a switched-off Email sent
        real mail, and a switched-off mirror list fetched from the mirrors.
        """
        self._require_enabled()
        if self.connection_tester is None:
            raise ValueError(f"Plugin '{self.id}' has no connection test")
        return await self.connection_tester()

    def describe(self, db: sqlite3.Connection | None = None) -> dict[str, Any]:
        status = self.status(db)
        return {
            "id": self.id,
            "display_name": self.display_name,
            "version": self.version,
            "description": self.description,
            "notice": self.notice,
            "kind": self.kind,
            "capabilities": list(self.capabilities),
            "enabled": self.is_enabled(),
            "config_schema": self.config_schema(),
            "configured": bool(status.get("configured")),
            "can_send": bool(status.get("can_send")),
            "can_receive": bool(status.get("can_receive")),
            "can_fetch": bool(status.get("can_fetch")),
            "status": status,
            "actions": list(self.action_ids),
            "docs_path": self.docs_path,
        }
