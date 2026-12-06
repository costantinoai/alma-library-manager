"""The embedding provider: local SPECTER2, or none.

The choice is stored in discovery_settings (key: ai.provider), and
``embedding_model`` follows it: that row is the model every reader filters vectors
by. Semantic Scholar's SPECTER2 vectors arrive whatever the choice, so SPECTER2 is
the model to read with no provider running as well.
"""

import logging
import sqlite3
from dataclasses import dataclass

from alma.ai.environment import activate_dependency_environment
from alma.ai.import_state import module_available
from alma.core.settings_helpers import upsert_discovery_setting
from alma.core.vector_blob import MODEL_DIMS

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LocalModelConfig:
    """Configuration for a local embedding model."""

    key: str
    hf_id: str
    dimension: int
    max_tokens: int
    query_prefix: str
    display_name: str
    description: str
    backend: str = "specter2"


LOCAL_MODELS: dict[str, LocalModelConfig] = {
    "specter2-base": LocalModelConfig(
        key="specter2-base",
        hf_id="allenai/specter2_base",
        dimension=MODEL_DIMS["allenai/specter2_base"],
        max_tokens=512,
        query_prefix="",
        display_name="SPECTER2 Base",
        description="Scientific papers · Local fallback",
        backend="specter2",
    ),
}

DEFAULT_LOCAL_MODEL = "specter2-base"

#: The runtimes that can compute a local SPECTER2 vector. Both write under the
#: same model key; the ONNX one is 8-bit (cosine to torch about 0.99).
TORCH_BACKEND = "specter2"
ONNX_BACKEND = "specter2-onnx"
_TORCH_MODULES = ("adapters", "transformers", "torch", "numpy")

#: Every value `ai.provider` can hold.
PROVIDERS: tuple[str, ...] = ("none", "local")


# ---------------------------------------------------------------------------
# Local SPECTER2
# ---------------------------------------------------------------------------


class LocalEmbeddingProvider:
    """Embedding provider using local SPECTER2 for scientific papers."""

    def __init__(self, model_key: str = DEFAULT_LOCAL_MODEL) -> None:
        self._config = LOCAL_MODELS.get(model_key, LOCAL_MODELS[DEFAULT_LOCAL_MODEL])

    @property
    def name(self) -> str:
        return "local"

    @property
    def dimension(self) -> int:
        return self._config.dimension

    @property
    def model_config(self) -> LocalModelConfig:
        return self._config

    @property
    def model_name(self) -> str:
        return self._config.hf_id

    @property
    def backend(self) -> str | None:
        """The runtime that computes vectors on this machine, or ``None``.

        The torch stack where it is installed (full precision, GPU when there
        is one); else the converted ONNX model of the lite image
        (`discovery.onnx_embedder`), which needs no torch. Imports nothing heavy
        and loads no model.
        """
        if all(module_available(module) for module in _TORCH_MODULES):
            return TORCH_BACKEND
        from alma.discovery import onnx_embedder

        return ONNX_BACKEND if onnx_embedder.is_available() else None

    def is_available(self) -> bool:
        """Whether a local SPECTER2 runtime can run here (torch, or the ONNX model)."""
        return self.backend is not None

    def unavailable_reason(self) -> str | None:
        """Why no local runtime can run here, for Settings and Activity; ``None`` when one can."""
        if self.backend is not None:
            return None
        from alma.discovery import onnx_embedder

        return (
            "Local SPECTER2 needs torch, transformers and adapters, or the converted ONNX model "
            f"(ONNX: {onnx_embedder.backend_status()[1]})"
        )

    def preflight(self) -> dict[str, str]:
        """Load the model and say what runs: backend, device, threads. For the job log."""
        if self.backend == ONNX_BACKEND:
            from alma.discovery.onnx_embedder import OnnxSpecterEmbedder

            embedder = OnnxSpecterEmbedder.get_instance(max_length=self._config.max_tokens)
            embedder.encode(["preflight"])
            return {"backend": ONNX_BACKEND, "device": "cpu", "threads": str(embedder.threads)}
        from alma.discovery.similarity import SpecterEmbedder

        embedder = SpecterEmbedder.get_instance(
            model_name=self._config.hf_id,
            max_length=self._config.max_tokens,
        )
        return {"backend": TORCH_BACKEND, "device": str(embedder.device)}

    def embed(self, texts: list[str]) -> list[list[float]]:
        """Embed texts using the configured local model."""
        if self.backend == ONNX_BACKEND:
            from alma.discovery.onnx_embedder import OnnxSpecterEmbedder

            embeddings = OnnxSpecterEmbedder.get_instance(max_length=self._config.max_tokens).encode(texts)
            return [row.tolist() for row in embeddings]
        from alma.discovery.similarity import SpecterEmbedder

        embedder = SpecterEmbedder.get_instance(
            model_name=self._config.hf_id,
            embedding_dim=self._config.dimension,
            max_length=self._config.max_tokens,
        )
        embeddings = embedder.encode(texts)
        return [row.tolist() for row in embeddings]


# ---------------------------------------------------------------------------
# Provider resolution helpers
# ---------------------------------------------------------------------------

def _read_setting(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    """Read a single value from the discovery_settings table."""
    try:
        row = conn.execute(
            "SELECT value FROM discovery_settings WHERE key = ?", (key,)
        ).fetchone()
        if row is not None:
            return row["value"] if isinstance(row, sqlite3.Row) else row[0]
    except sqlite3.OperationalError:
        pass
    return default


def configured_provider_name(conn: sqlite3.Connection) -> str:
    """The stored choice, whether or not that provider can run."""
    return _read_setting(conn, "ai.provider", "none").strip().lower() or "none"


def expected_embedding_model(conn: sqlite3.Connection) -> str:
    """The model readers filter by: the local model's, or SPECTER2 with no provider."""
    from alma.discovery.defaults import DISCOVERY_SETTINGS_DEFAULTS

    if configured_provider_name(conn) == "local":
        model_key = _read_setting(conn, "ai.local_model", DEFAULT_LOCAL_MODEL)
        return (LOCAL_MODELS.get(model_key) or LOCAL_MODELS[DEFAULT_LOCAL_MODEL]).hf_id
    return DISCOVERY_SETTINGS_DEFAULTS["embedding_model"]


def sync_embedding_model(conn: sqlite3.Connection) -> None:
    """Make ``embedding_model`` follow the provider. The caller owns the unit."""
    upsert_discovery_setting(conn, "embedding_model", expected_embedding_model(conn))


def get_active_provider(conn: sqlite3.Connection) -> LocalEmbeddingProvider | None:
    """Return the local provider when it is selected and can run, else None.

    With no local provider selected this is one settings read: it activates no
    dependency environment and imports nothing (task 100). Callers on hot paths
    (scoring, Health) reach it once per candidate or per rebuild.
    """
    if configured_provider_name(conn) != "local":
        return None
    from alma.core.compute_profile import is_light

    if is_light(conn):
        # Light profile: no torch and no heavy computation, whatever is
        # selected. The one local computation it runs is the small ONNX
        # embedder of the lite image (ledger 121): a paper Semantic Scholar has
        # no vector for still gets one. `ai.provider = none` switches it off.
        provider = LocalEmbeddingProvider(
            model_key=_read_setting(conn, "ai.local_model", DEFAULT_LOCAL_MODEL)
        )
        return provider if provider.backend == ONNX_BACKEND else None
    # Keep optional imports aligned with the dependency env selected in Settings.
    activate_dependency_environment(conn)

    provider = LocalEmbeddingProvider(
        model_key=_read_setting(conn, "ai.local_model", DEFAULT_LOCAL_MODEL)
    )
    if not provider.is_available():
        logger.warning("Embedding provider 'local' is configured but not available")
        return None
    return provider


def light_can_embed() -> bool:
    """Light mode has a local embedder on this machine: the ONNX model, and no torch needed.

    The capability, whatever `ai.provider` says: the embedding task exists and
    Settings shows the switch. Whether it RUNS is `get_active_provider`.
    """
    return LocalEmbeddingProvider().backend == ONNX_BACKEND


def light_mode_reason(conn: sqlite3.Connection) -> str | None:
    """In words for the user, why no vector can be computed: light mode, or None.

    The ONE message every refused AI action shows (compute vectors, semantic
    search, the Health task), so the reason reads the same everywhere. Not
    given where light mode has its own embedder (`light_can_embed`): there the
    reason, if any, is that the provider is switched off.
    """
    from alma.core.compute_profile import compute_profile_status

    status = compute_profile_status(conn)
    if status.profile != "light" or light_can_embed():
        return None
    if status.forced_by_env:
        return "AI is off: this server runs in light mode (set by its operator)."
    return "AI is off: light mode is on. Turn it off in Settings to compute vectors locally."


def list_available_providers(
    conn: sqlite3.Connection | None = None,
) -> list[dict]:
    """Return information about each known embedding provider.

    Each entry contains:
    - name: Provider identifier.
    - dimension: Embedding vector dimension.
    - available: Whether the provider can be used right now.
    - reason: Human-readable explanation when not available.
    """
    if conn is not None:
        activate_dependency_environment(conn)

    providers_info: list[dict] = []

    # Local SPECTER2 stack
    current_model_key = DEFAULT_LOCAL_MODEL
    if conn is not None:
        current_model_key = _read_setting(conn, "ai.local_model", DEFAULT_LOCAL_MODEL)
    local_provider = LocalEmbeddingProvider(model_key=current_model_key)
    local_available = local_provider.is_available()
    if local_available:
        local_reason = None
    else:
        local_reason = local_provider.unavailable_reason()
    # Probe torch for the device the local SPECTER2 encoder will use.
    # Match SpecterEmbedder._resolve_device() exactly: prefer CUDA when
    # torch sees an available GPU, otherwise CPU. Done with a small
    # try/except so missing torch (lite variant) just reports None.
    # Only when local AI is the active provider: importing torch maps ~1 GB
    # of libraries into the server, which a status read with AI off must not
    # do (task 100: libtorch stayed mapped on a Pi with ai.provider = none).
    local_device: str | None = None
    if (
        local_available
        and conn is not None
        and configured_provider_name(conn) == "local"
        and get_active_provider(conn) is not None
    ):
        try:
            import torch  # type: ignore

            local_device = "cuda" if torch.cuda.is_available() else "cpu"
        except Exception:
            local_device = None

    providers_info.append({
        "name": "local",
        "display_name": "Local SPECTER2",
        "model_display_name": local_provider.model_config.display_name,
        "provider_type": "local_embedding",
        "icon": "cpu",
        "description": "Compute missing scientific-paper vectors with local SPECTER2.",
        "canonical_model": local_provider.model_name,
        "dimension": local_provider.dimension,
        "available": local_available,
        "reason": local_reason,
        "device": local_device,
        "local_models": [
            {
                "key": m.key,
                "display_name": m.display_name,
                "description": m.description,
                "dimension": m.dimension,
                "hf_id": m.hf_id,
                "backend": m.backend,
            }
            for m in LOCAL_MODELS.values()
        ],
        "selected_model": current_model_key,
    })

    return providers_info
