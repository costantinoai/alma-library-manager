#!/usr/bin/env python3
"""Build the SPECTER2 ONNX model ALMa's lite image ships.

SPECTER2 (encoder `allenai/specter2_base` plus the proximity adapter
`allenai/specter2`) is loaded the way ALMa's torch embedder loads it, exported to
ONNX with the `[CLS]` vector as its one output, and, by default, quantised to
8-bit. The 8-bit file runs on a small machine without torch (ONNX Runtime,
about 330 MB of memory on a Raspberry Pi 4); `--fp32` keeps the full-precision
weights, for machines with the memory to spare or a GPU.

The output folder gets `model.onnx`, `tokenizer.json`, `selftest.json` (one
text and the vector this model gives for it on the build machine: the app
recomputes it at first load and refuses to run where the result differs),
`SHA256SUMS`, and the `LICENSE` and `README.md` of `third_party/specter2-onnx/`
(Apache 2.0 text and the statement of changes that the license asks for).

Needs torch, transformers, adapters, onnx and onnxruntime. It runs at build
time only (a Docker build stage, or a developer's machine); nothing of it is
imported by the app.

Usage: build_specter2_onnx.py <out_dir> [--offline] [--fp32]
  --offline   use the Hugging Face cache only (no download)
  --fp32      keep the full-precision weights (no 8-bit quantisation)
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

# The revisions the statement of changes names (third_party/specter2-onnx/README.md).
BASE_REPO, BASE_REVISION = "allenai/specter2_base", "3447645e1def9117997203454fa4495937bfbd83"
ADAPTER_REPO, ADAPTER_REVISION = "allenai/specter2", "2081559630a80fc5851d8f798a05ba81e9468089"
ADAPTER_KEY = "specter2"
MAX_TOKENS = 512
OPSET = 14
NOTICES = Path(__file__).resolve().parents[1] / "third_party" / "specter2-onnx"
SELFTEST_TEXT = (
    "Attention is all you need[SEP]We propose a network architecture based solely on attention "
    "mechanisms, dispensing with recurrence and convolutions entirely."
)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main(argv: list[str]) -> int:
    args = [a for a in argv if not a.startswith("--")]
    if len(args) != 1:
        print(__doc__)
        return 2
    out = Path(args[0])
    offline = "--offline" in argv
    full_precision = "--fp32" in argv
    if offline:
        os.environ["HF_HUB_OFFLINE"] = "1"
        os.environ["TRANSFORMERS_OFFLINE"] = "1"

    import torch
    from adapters import AutoAdapterModel
    from huggingface_hub import snapshot_download
    from onnxruntime.quantization import QuantType, quantize_dynamic
    from transformers import AutoTokenizer

    base_dir = snapshot_download(BASE_REPO, revision=BASE_REVISION, local_files_only=offline)
    adapter_dir = snapshot_download(ADAPTER_REPO, revision=ADAPTER_REVISION, local_files_only=offline)
    tokenizer = AutoTokenizer.from_pretrained(base_dir, local_files_only=True)
    model = AutoAdapterModel.from_pretrained(base_dir, local_files_only=True)
    model.load_adapter(adapter_dir, load_as=ADAPTER_KEY, set_active=True)
    model.set_active_adapters(ADAPTER_KEY)
    if ADAPTER_KEY not in str(model.active_adapters):
        raise RuntimeError(f"adapter {ADAPTER_REPO} is not active after loading: {model.active_adapters!r}")
    model.eval()

    class ClsVector(torch.nn.Module):
        """The paper embedding: the [CLS] vector of the last hidden layer."""

        def __init__(self, inner: torch.nn.Module) -> None:
            super().__init__()
            self.inner = inner

        def forward(self, input_ids, attention_mask, token_type_ids):
            return self.inner(
                input_ids=input_ids, attention_mask=attention_mask, token_type_ids=token_type_ids
            ).last_hidden_state[:, 0, :]

    example = tokenizer(
        ["A title[SEP]An abstract.", "Another title[SEP]A second, longer abstract about vision."],
        padding=True, truncation=True, max_length=MAX_TOKENS, return_tensors="pt",
    )
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as work:
        full = Path(work) / "specter2_fp32.onnx"
        dynamic = {0: "batch", 1: "seq"}
        torch.onnx.export(
            ClsVector(model),
            (example["input_ids"], example["attention_mask"], example["token_type_ids"]),
            str(full),
            input_names=["input_ids", "attention_mask", "token_type_ids"],
            output_names=["cls"],
            dynamic_axes={
                "input_ids": dynamic, "attention_mask": dynamic, "token_type_ids": dynamic, "cls": {0: "batch"},
            },
            opset_version=OPSET,
            do_constant_folding=True,
        )
        # The 8-bit file is the default; --fp32 ships the exported weights as they are.
        if full_precision:
            shutil.copyfile(full, out / "model.onnx")
        else:
            quantize_dynamic(str(full), str(out / "model.onnx"), weight_type=QuantType.QInt8)

    shutil.copyfile(Path(base_dir) / "tokenizer.json", out / "tokenizer.json")
    for name in ("LICENSE", "README.md"):
        shutil.copyfile(NOTICES / name, out / name)

    # The reference vector: this very file, run as the app runs it.
    import numpy as np
    import onnxruntime
    from tokenizers import Tokenizer

    plain = Tokenizer.from_file(str(out / "tokenizer.json"))
    plain.enable_truncation(max_length=MAX_TOKENS)
    plain.no_padding()
    item = plain.encode(SELFTEST_TEXT)
    session = onnxruntime.InferenceSession(str(out / "model.onnx"), providers=["CPUExecutionProvider"])
    vector = session.run(["cls"], {
        "input_ids": np.asarray([item.ids], dtype=np.int64),
        "attention_mask": np.asarray([item.attention_mask], dtype=np.int64),
        "token_type_ids": np.asarray([item.type_ids], dtype=np.int64),
    })[0][0]
    (out / "selftest.json").write_text(
        json.dumps({"text": SELFTEST_TEXT, "vector": [round(float(x), 6) for x in vector]})
    )

    sums = "".join(
        f"{_sha256(out / name)}  {name}\n" for name in ("model.onnx", "tokenizer.json", "selftest.json")
    )
    (out / "SHA256SUMS").write_text(sums)
    print(sums, end="")
    print(f"wrote {out} ({(out / 'model.onnx').stat().st_size} bytes of model)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
