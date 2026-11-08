"""SMTP integration plugin for the Alerts delivery protocol."""

from __future__ import annotations

import asyncio
import sqlite3
from typing import Annotated

from pydantic import Field

from alma.core.secrets import SECRET_SMTP_PASSWORD
from alma.plugins.configs import StrictPluginConfig, settings_backed_config
from alma.plugins.manifest import SEND, PluginManifest


class EmailConfig(StrictPluginConfig):
    host: str = Field(
        "", title="SMTP host", json_schema_extra={"x-alma-order": 10, "x-alma-required": True}
    )
    port: Annotated[int, Field(ge=1, le=65535)] = Field(
        587,
        title="Port",
        json_schema_extra={"x-alma-order": 20},
    )
    username: str = Field(
        "",
        title="Username",
        json_schema_extra={"x-alma-order": 30, "x-alma-adds": "a login, for servers that ask for one"},
    )
    password: str = Field(
        "",
        title="Password",
        description="SMTP password or app key. Stored in the secret store.",
        json_schema_extra={
            "x-alma-secret": True,
            "x-alma-order": 40,
            "x-alma-adds": "a login, for servers that ask for one",
        },
    )
    from_address: str = Field(
        "",
        title="From address",
        json_schema_extra={"x-alma-order": 50, "x-alma-required": True},
    )
    recipients: str = Field(
        "",
        title="Recipients",
        description="Comma-separated recipient addresses.",
        json_schema_extra={"x-alma-order": 60, "x-alma-required": True},
    )
    use_tls: bool = Field(
        True,
        title="Use STARTTLS",
        json_schema_extra={"x-alma-order": 70},
    )


#: The flat settings keys Email has always stored its fields under. They stay,
#: so existing profiles need no migration; the shared reader maps them.
_SETTING_KEYS = {
    "host": "smtp_host",
    "port": "smtp_port",
    "username": "smtp_username",
    "from_address": "smtp_from",
    "recipients": "smtp_to",
    "use_tls": "smtp_use_tls",
}

# The ONE reader (and writer) of Email's settings. Settings → Plugins → Email
# shows `read_config`, and `mailer.get_email_notifier` builds the sender from
# it, so what Settings shows is what sends. The password lives in the secret
# store and reads back masked.
read_config, write_config = settings_backed_config(
    "email",
    EmailConfig,
    secrets={"password": SECRET_SMTP_PASSWORD},
    keys=_SETTING_KEYS,
)


def status(_db: sqlite3.Connection | None) -> dict:
    from alma.addons.alerts.mailer import get_email_notifier

    configured = bool(get_email_notifier().is_configured)
    return {
        "configured": configured,
        "can_send": configured,
        "can_receive": False,
    }


async def send_alert(papers: list[dict], alert_name: str) -> bool:
    from alma.addons.alerts.mailer import get_email_notifier

    return await get_email_notifier().send_paper_alert(
        recipients=None,
        papers=papers,
        alert_name=alert_name,
    )


async def test_connection() -> dict:
    """Log in to the SMTP server. Sends nothing: it also runs right after a save."""
    from alma.addons.alerts.mailer import get_email_notifier

    return await asyncio.to_thread(get_email_notifier().check_login)


def secret_values() -> tuple[str, ...]:
    from alma.addons.alerts.mailer import get_smtp_password

    return (get_smtp_password() or "",)


EMAIL_PLUGIN = PluginManifest(
    id="email",
    display_name="Email",
    version="2.0.0",
    description="Deliver alert digests over SMTP.",
    kind="integration",
    capabilities=(SEND,),
    config_model=EmailConfig,
    read_config=read_config,
    write_config=write_config,
    status_factory=status,
    docs_path="/plugins/email/",
    alert_sender=send_alert,
    connection_tester=test_connection,
    action_ids=("test",),
    secret_values=secret_values,
)

__all__ = ["EMAIL_PLUGIN", "EmailConfig"]
