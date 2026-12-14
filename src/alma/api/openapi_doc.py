"""The OpenAPI document as the docs bundle it (``docs/openapi.json``)."""

from __future__ import annotations

import json

from fastapi import FastAPI


def render_openapi(app: FastAPI) -> str:
    """``app.openapi()`` as the text of ``docs/openapi.json``.

    Two-space indent, non-ASCII kept as written, one closing newline: the
    file the export script writes and the test compares.
    """
    return json.dumps(app.openapi(), indent=2, ensure_ascii=False) + "\n"
