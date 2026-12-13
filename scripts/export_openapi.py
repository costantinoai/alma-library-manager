#!/usr/bin/env python3
"""Write the app's OpenAPI document to docs/openapi.json.

Run from the repository root with the backend environment:
``.venv/bin/python scripts/export_openapi.py``.
"""

from pathlib import Path

from alma.api.app import app
from alma.api.openapi_doc import render_openapi

DOC = Path(__file__).resolve().parents[1] / "docs" / "openapi.json"
DOC.write_text(render_openapi(app), encoding="utf-8")
print(f"wrote {DOC}")
