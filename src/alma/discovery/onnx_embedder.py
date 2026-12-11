"""SPECTER2 on ONNX Runtime: the one local encoder of ALMa (ledger 129).

SPECTER2 (encoder plus proximity adapter) is converted once to ONNX at full
precision (`scripts/build_specter2_onnx.py`; license and statement of changes in
`third_party/specter2-onnx/`) and shipped in every image. This module runs it
with ONNX Runtime and the `tokenizers` library: input text
`similarity.prepare_text_specter2`, truncation at 512 tokens, the `[CLS]` vector
of 768 values. Measured against the torch encoder it replaced: cosine at least
0.9999998 and the same ten nearest neighbours for 400 of 400 papers
(`tasks/129/parity.md`), so its vectors sit in Semantic Scholar's `specter_v2`
space like the ones S2 serves.

The execution provider is chosen at run time from what the installed runtime
offers: CUDA when the GPU build (`onnxruntime-gpu`) is installed, the CPU
otherwise and always behind it (:func:`execution_providers`).

Nothing here is imported at startup: the first embedding loads the model.
"""

from __future__ import annotations

import hashlib
import logging
import os
import threading
from pathlib import Path
from typing import TYPE_CHECKING

from alma.ai.import_state import module_available
from alma.core.vector_blob import MODEL_DIMS

if TYPE_CHECKING:
    import numpy

logger = logging.getLogger(__name__)

# ONNX Runtime's GPU build (1.32, OneDS telemetry, Linux too) sends usage events
# to Microsoft as soon as it is imported, unless this variable is set before the
# import. This module is the one place ALMa imports ONNX Runtime, so it switches
# that off here; an operator who sets the variable keeps their value.
os.environ.setdefault("ORT_DISABLE_TELEMETRY", "1")

MODEL_DIR_ENV = "ALMA_ONNX_MODEL_DIR"
DEFAULT_MODEL_DIR = "/opt/alma/models/specter2-onnx"
MODEL_FILE = "model.onnx"
TOKENIZER_FILE = "tokenizer.json"
SUMS_FILE = "SHA256SUMS"
SELFTEST_FILE = "selftest.json"
#: Lowest cosine between the reference vector of the model folder and what this
#: machine computes for the same text. The same file on another CPU or a GPU
#: differs in the last digits only; a runtime that mishandles the model gives
#: unrelated vectors (measured under ARM emulation: cosine about -0.07).
SELFTEST_MIN_COSINE = 0.98
EMBEDDING_DIM = MODEL_DIMS["allenai/specter2_base"]
#: The encoder a local vector was computed with, stored on its row
#: (`publication_embeddings.encoder`, `embeddings.store_local_vectors`). A local
#: vector without it was made by an older encoder (torch, or the 8-bit ONNX model
#: of the retired lite image) and is computed again once.
ENCODER = "specter2-onnx-fp32"
CUDA_PROVIDER = "CUDAExecutionProvider"
CPU_PROVIDER = "CPUExecutionProvider"
_REQUIRED_MODULES = ("onnxruntime", "tokenizers", "numpy")

_checked: dict[str, tuple[bool, str]] = {}
_lock = threading.Lock()


def model_dir() -> Path:
    """Where the converted model lives: the image's folder, or `ALMA_ONNX_MODEL_DIR`."""
    return Path(os.environ.get(MODEL_DIR_ENV) or DEFAULT_MODEL_DIR)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def backend_status() -> tuple[bool, str]:
    """``(usable, reason)`` for the ONNX backend. Never raises, never loads the model.

    Usable = the runtime packages are installed and the model folder holds the
    files with the checksums of its `SHA256SUMS`. The checksum of a folder is
    computed once per process: a file that changes later is caught at the next
    start. The reason says what is missing, for Settings and Activity.
    """
    missing = [name for name in _REQUIRED_MODULES if not module_available(name)]
    if missing:
        return False, f"not installed: {', '.join(missing)}"
    folder = model_dir()
    key = str(folder)
    with _lock:
        if key in _checked:
            return _checked[key]
        status = _check_folder(folder)
        _checked[key] = status
        return status


def _check_folder(folder: Path) -> tuple[bool, str]:
    sums_path = folder / SUMS_FILE
    if not sums_path.is_file():
        return False, f"no model in {folder}"
    expected: dict[str, str] = {}
    for line in sums_path.read_text().splitlines():
        parts = line.split()
        if len(parts) == 2:
            expected[parts[1].lstrip("*")] = parts[0]
    for name in (MODEL_FILE, TOKENIZER_FILE, SELFTEST_FILE):
        path = folder / name
        if not path.is_file():
            return False, f"{name} is missing in {folder}"
        if name not in expected:
            return False, f"{name} has no checksum in {sums_path}"
        if _sha256(path) != expected[name]:
            return False, f"{name} in {folder} does not match its checksum (damaged or replaced file)"
    return True, "ok"


def is_available() -> bool:
    return backend_status()[0]


def execution_providers() -> list[str]:
    """The providers a session is made with: CUDA first when the runtime has it, the CPU always.

    The GPU build of ONNX Runtime lists CUDA whether or not this machine has a
    GPU; ONNX Runtime then runs on the next provider, the CPU, and
    :func:`session_device` reports what the session really uses. With CUDA on
    offer, the CUDA and cuDNN libraries of the pip wheels are loaded first
    (`onnxruntime.preload_dlls`), as ONNX Runtime's CUDA documentation asks.
    """
    import onnxruntime

    if CUDA_PROVIDER in onnxruntime.get_available_providers():
        onnxruntime.preload_dlls()
        return [CUDA_PROVIDER, CPU_PROVIDER]
    return [CPU_PROVIDER]


def session_device(session) -> str:
    """``cuda`` or ``cpu``: the provider the session runs on, for Settings and Activity."""
    return "cuda" if session.get_providers()[0] == CUDA_PROVIDER else "cpu"


def model_present() -> bool:
    """The runtime packages and the model files are there. No checksum: for defaults read at import."""
    folder = model_dir()
    return all(module_available(name) for name in _REQUIRED_MODULES) and all(
        (folder / name).is_file() for name in (MODEL_FILE, TOKENIZER_FILE, SELFTEST_FILE, SUMS_FILE)
    )


class OnnxSpecterEmbedder:
    """Lazy SPECTER2 embedder on ONNX Runtime. One instance per process."""

    _instance: OnnxSpecterEmbedder | None = None
    _instance_lock = threading.Lock()

    def __init__(self, *, max_length: int = 512, threads: int = 1) -> None:
        self._max_length = int(max_length)
        self._threads = max(1, int(threads))
        self._session = None
        self._tokenizer = None
        self._device: str | None = None
        self._load_lock = threading.Lock()

    @classmethod
    def get_instance(cls, *, max_length: int = 512, threads: int = 1) -> OnnxSpecterEmbedder:
        with cls._instance_lock:
            current = cls._instance
            if current is None or current._max_length != int(max_length) or current._threads != max(1, int(threads)):
                current = cls(max_length=max_length, threads=threads)
                cls._instance = current
            return current

    @property
    def threads(self) -> int:
        return self._threads

    @classmethod
    def loaded_device(cls) -> str | None:
        """The device of the process's loaded model, or ``None`` before the first computation."""
        current = cls._instance
        return None if current is None or current._session is None else current._device

    @property
    def device(self) -> str:
        """``cuda`` or ``cpu``, the device the loaded session runs on. Loads the model."""
        self._load()
        return str(self._device)

    def _load(self):
        with self._load_lock:
            if self._session is not None:
                return self._session, self._tokenizer
            usable, reason = backend_status()
            if not usable:
                raise RuntimeError(f"SPECTER2 ONNX model cannot be used: {reason}")
            import onnxruntime
            from tokenizers import Tokenizer

            folder = model_dir()
            options = onnxruntime.SessionOptions()
            # A background fill on a small machine: one thread, so the app stays responsive.
            options.intra_op_num_threads = self._threads
            options.inter_op_num_threads = 1
            session = onnxruntime.InferenceSession(
                str(folder / MODEL_FILE), options, providers=execution_providers()
            )
            tokenizer = Tokenizer.from_file(str(folder / TOKENIZER_FILE))
            tokenizer.enable_truncation(max_length=self._max_length)
            tokenizer.no_padding()
            problem = _selftest_problem(folder, session, tokenizer)
            if problem:
                # Wrong vectors are worse than none: they would be stored and
                # ranked on. The backend is off for this process, with the reason.
                with _lock:
                    _checked[str(folder)] = (False, problem)
                logger.error("SPECTER2 ONNX model refused: %s", problem)
                raise RuntimeError(f"SPECTER2 ONNX model cannot be used: {problem}")
            self._session, self._tokenizer = session, tokenizer
            self._device = session_device(session)
            logger.info(
                "SPECTER2 ONNX model loaded from %s on %s (%d thread(s))", folder, self._device, self._threads
            )
            return session, tokenizer

    def encode(self, texts: list[str]) -> numpy.ndarray:
        """Encode texts to SPECTER2 vectors ([CLS] pooling)."""
        import numpy as np

        session, tokenizer = self._load()
        # One text per run, never a padded batch: padding changes the last
        # digits of a vector, and a paper's vector must not depend on the
        # papers it was computed with. One CPU thread gains nothing from batching.
        vectors = [_run_one(session, tokenizer, str(text or "").strip() or "empty") for text in texts]
        if not vectors:
            return np.zeros((0, EMBEDDING_DIM), dtype=np.float32)
        return np.asarray(np.stack(vectors), dtype=np.float32)


def _run_one(session, tokenizer, text: str):
    import numpy as np

    item = tokenizer.encode(text)
    feeds = {
        "input_ids": np.asarray([item.ids], dtype=np.int64),
        "attention_mask": np.asarray([item.attention_mask], dtype=np.int64),
        "token_type_ids": np.asarray([item.type_ids], dtype=np.int64),
    }
    return session.run(["cls"], feeds)[0][0]


def _selftest_problem(folder: Path, session, tokenizer) -> str | None:
    """Recompute the folder's reference vector on this machine; a reason when it differs.

    The checksum says the file is the one that was built. It cannot say that
    this machine's runtime computes with it correctly: under ARM emulation the
    same file gave vectors unrelated to the right ones. One text, once per
    process, before any paper is embedded.
    """
    import json

    import numpy as np

    try:
        reference = json.loads((folder / SELFTEST_FILE).read_text())
        expected = np.asarray(reference["vector"], dtype=np.float32)
        got = np.asarray(_run_one(session, tokenizer, str(reference["text"])), dtype=np.float32)
    except Exception as exc:
        return f"its self-test could not run ({type(exc).__name__}: {exc})"
    denominator = float(np.linalg.norm(expected) * np.linalg.norm(got))
    cosine = float(expected @ got) / denominator if denominator > 0 and expected.shape == got.shape else 0.0
    if cosine < SELFTEST_MIN_COSINE:
        return (
            f"this machine computes a wrong vector with it (self-test cosine {cosine:.3f}, "
            f"needs {SELFTEST_MIN_COSINE}); no vector is computed here"
        )
    return None
