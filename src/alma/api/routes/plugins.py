"""Central external-integration routes.

The manifest registry owns discovery, activation, generated configuration
schema/storage, status, and actions. Integrations only implement their declared
send/receive seams.
"""

from __future__ import annotations

import logging
import sqlite3

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, ConfigDict, ValidationError

from alma.api.deps import get_current_user, get_db
from alma.api.models import ErrorResponse, PluginConfigResponse, PluginInfo
from alma.core.redaction import redact_sensitive_text

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/plugins",
    tags=["plugins"],
    responses={
        401: {"model": ErrorResponse, "description": "Unauthorized"},
        500: {"model": ErrorResponse, "description": "Internal Server Error"},
    },
)


def _get_registry():
    # Call-time resolution keeps the dependency replaceable in contract tests.
    from alma.api.deps import get_plugin_registry

    return get_plugin_registry()


def _to_plugin_info(described: dict) -> PluginInfo:
    return PluginInfo.model_validate(described)


def _manifest_or_404(plugin_id: str):
    try:
        return _get_registry().get(plugin_id)
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Plugin '{plugin_id}' not found",
        ) from exc


@router.get(
    "",
    response_model=list[PluginInfo],
    summary="List external integrations",
    description=(
        "Every registered external integration, its send/receive capabilities, "
        "generated configuration schema, activation, and direction status."
    ),
)
def list_plugins(
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> list[PluginInfo]:
    try:
        return [_to_plugin_info(entry) for entry in _get_registry().describe_all(db)]
    except Exception as exc:
        logger.error(
            "Error listing integrations: %s",
            redact_sensitive_text(str(exc)),
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to list integrations",
        ) from exc


class PluginActivation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


@router.put(
    "/{plugin_id}/enabled",
    response_model=PluginInfo,
    summary="Activate or deactivate an integration",
    description=(
        "Deactivation retains credentials/configuration, stops capture polling "
        "and Alert delivery, and removes the integration's Home status pills."
    ),
)
def set_plugin_enabled(
    plugin_id: str,
    payload: PluginActivation,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> PluginInfo:
    manifest = _manifest_or_404(plugin_id)
    manifest.set_enabled(payload.enabled)
    return _to_plugin_info(manifest.describe(db))


@router.get(
    "/{plugin_id}/config",
    response_model=PluginConfigResponse,
    summary="Read validated integration configuration",
)
def get_plugin_config(
    plugin_id: str,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> PluginConfigResponse:
    manifest = _manifest_or_404(plugin_id)
    return PluginConfigResponse(plugin_id=plugin_id, config=manifest.config(db))


@router.put(
    "/{plugin_id}/config",
    response_model=PluginConfigResponse,
    summary="Validate and replace integration configuration",
)
def update_plugin_config(
    plugin_id: str,
    payload: dict,
    db: sqlite3.Connection = Depends(get_db),
    _user: dict = Depends(get_current_user),
) -> PluginConfigResponse:
    manifest = _manifest_or_404(plugin_id)
    try:
        config = manifest.save_config(db, payload)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors()) from exc
    return PluginConfigResponse(plugin_id=plugin_id, config=config)
