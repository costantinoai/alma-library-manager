# SPECTER2 as ONNX (8-bit), as shipped in ALMa's lite image

This folder documents a model file that ALMa's `lite` image contains under
`/opt/alma/models/specter2-onnx/`. The file is built by
`scripts/build_specter2_onnx.py`; it is not stored in this repository.

## What it is

A converted copy of SPECTER2, the scientific-paper embedding model of the
Allen Institute for AI:

| Part | Source | Revision |
|---|---|---|
| Encoder | `allenai/specter2_base` on Hugging Face | `3447645e1def9117997203454fa4495937bfbd83` |
| Proximity adapter | `allenai/specter2` on Hugging Face | `2081559630a80fc5851d8f798a05ba81e9468089` |

Both are published under the Apache License 2.0 (`LICENSE` in this folder).

## Changes made to the original files

The model file in the image is a modified copy. The changes are:

1. the proximity adapter is loaded into the encoder and made the active adapter, as ALMa's
   own embedder does (`allenai/specter2` loaded as `specter2`);
2. the model is exported to ONNX (opset 14) with one output, the `[CLS]` vector (768 values)
   of the last hidden layer, which is the paper embedding;
3. the weights are quantised to 8-bit integers (ONNX Runtime dynamic quantisation), which
   makes the file about four times smaller and changes the vectors slightly.

The tokenizer file (`tokenizer.json`) is copied unchanged from `allenai/specter2_base`.

## Files in the image

| File | Content |
|---|---|
| `model.onnx` | the converted model |
| `tokenizer.json` | the tokenizer of `allenai/specter2_base`, unchanged |
| `LICENSE` | Apache License 2.0 |
| `README.md` | this file |
| `selftest.json` | one text and the vector the model gives for it on the build machine; recomputed at first load, and the model is not used where the result differs |
| `SHA256SUMS` | checksums of `model.onnx`, `tokenizer.json` and `selftest.json`, checked before the model is used |

## Not part of ALMa's own license

ALMa is published under its own license (`LICENSE` at the top of the repository). The
model file keeps the Apache License 2.0 of its authors. Citation, as the model card of
`allenai/specter2` gives it: Amanpreet Singh, Mike D'Arcy, Arman Cohan, Doug Downey and
Sergey Feldman, "SciRepEval: A Multi-Format Benchmark for Scientific Document
Representations", Conference on Empirical Methods in Natural Language Processing, 2022.
