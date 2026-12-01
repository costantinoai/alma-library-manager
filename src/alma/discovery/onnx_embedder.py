"""SPECTER2 without torch: the 8-bit ONNX model of the lite image (ledger 121 step 1).

A small machine (a Raspberry Pi) cannot hold torch, so the lite image carries
SPECTER2 converted to ONNX (`scripts/build_specter2_onnx.py`; license and
statement of changes in `third_party/specter2-onnx/`). This module runs it with
ONNX Runtime and the `tokenizers` library: same input text
(`similarity.prepare_text_specter2`), same truncation at 512 tokens, same
`[CLS]` vector of 768 values as the torch embedder, so both write under one
model key. The weights are 8-bit: vectors agree with torch's to about 0.99
cosine, not exactly.

Nothing here is imported at startup: the first embedding loads the model
(about 330 MB of memory on a Pi 4).
"""

from __future__ import annotations

import hashlib
import logging
import os
import threading
from pathlib import Path
from typing import TYPE_CHECKING

from alma.ai.import_state import module_available

if TYPE_CHECKING:
    import numpy

logger = logging.getLogger(__name__)

MODEL_DIR_ENV = "ALMA_ONNX_MODEL_DIR"
DEFAULT_MODEL_DIR = "/opt/alma/models/specter2-onnx"
MODEL_FILE = "model.onnx"
TOKENIZER_FILE = "tokenizer.json"
SUMS_FILE = "SHA256SUMS"
EMBEDDING_DIM = 768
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
    for name in (MODEL_FILE, TOKENIZER_FILE):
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


def model_present() -> bool:
    """The runtime packages and the model files are there. No checksum: for defaults read at import."""
    folder = model_dir()
    return all(module_available(name) for name in _REQUIRED_MODULES) and all(
        (folder / name).is_file() for name in (MODEL_FILE, TOKENIZER_FILE, SUMS_FILE)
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
                str(folder / MODEL_FILE), options, providers=["CPUExecutionProvider"]
            )
            tokenizer = Tokenizer.from_file(str(folder / TOKENIZER_FILE))
            tokenizer.enable_truncation(max_length=self._max_length)
            tokenizer.no_padding()
            self._session, self._tokenizer = session, tokenizer
            logger.info("SPECTER2 ONNX model loaded from %s (%d thread(s))", folder, self._threads)
            return session, tokenizer

    def encode(self, texts: list[str]) -> numpy.ndarray:
        """Encode texts to SPECTER2 vectors ([CLS] pooling), as the torch embedder does."""
        import numpy as np

        session, tokenizer = self._load()
        vectors = []
        # One text per run, never a padded batch: with 8-bit weights a padded
        # batch gives slightly different vectors than the same texts alone
        # (measured: cosine down to 0.995), and one CPU thread gains nothing
        # from batching. A paper's vector must not depend on its neighbours.
        for text in texts:
            item = tokenizer.encode(str(text or "").strip() or "empty")
            feeds = {
                "input_ids": np.asarray([item.ids], dtype=np.int64),
                "attention_mask": np.asarray([item.attention_mask], dtype=np.int64),
                "token_type_ids": np.asarray([item.type_ids], dtype=np.int64),
            }
            vectors.append(session.run(["cls"], feeds)[0][0])
        if not vectors:
            return np.zeros((0, EMBEDDING_DIM), dtype=np.float32)
        return np.asarray(np.stack(vectors), dtype=np.float32)
