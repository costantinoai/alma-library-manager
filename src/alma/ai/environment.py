"""The AI dependencies, read from the backend's own Python.

ALMa runs from one environment (the repository ``.venv`` on a source install,
``/opt/venv`` in the images) that carries ONNX Runtime and tokenizers. The
setting that pointed the AI imports at another interpreter was retired on
2026-12-13 (owner decision ASK-6, migration 88): the AI card shows this
Python and what it can import, read-only.
"""

from __future__ import annotations

import importlib.metadata
import sys

from alma.ai.import_state import module_available


def runtime_python() -> dict[str, str]:
    """The interpreter the backend runs in: its executable and version."""
    return {"python_executable": sys.executable, "python_version": sys.version.split()[0]}


def check_packages(
    package_map: dict[str, str],
    dist_name_map: dict[str, str],
) -> dict[str, dict]:
    """Whether the running backend can import each package, and its version.

    Parameters
    ----------
    package_map : dict[str, str]
        Display name -> importable module name.
    dist_name_map : dict[str, str]
        Module name -> distribution name, where they differ (``sklearn``).

    Returns
    -------
    dict[str, dict]
        Display name -> ``{"installed": bool, "version": str | None}``.
    """
    result: dict[str, dict] = {}
    for display_name, module_name in package_map.items():
        installed = module_available(module_name)
        version: str | None = None
        if installed:
            dist_name = dist_name_map.get(module_name, module_name)
            # A module importable without installed metadata (a vendored
            # copy) has no version to show; that is not an error.
            try:
                version = importlib.metadata.version(dist_name)
            except importlib.metadata.PackageNotFoundError:
                version = None
        result[display_name] = {"installed": installed, "version": version}
    return result
