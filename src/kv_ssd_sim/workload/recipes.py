"""Compact deterministic kvlab prompts, expanded only when a request enters vLLM."""

import hashlib
from functools import lru_cache


def block_bytes(seed, size):
    import numpy as np

    raw = hashlib.shake_256(seed.encode()).digest(2 * size)
    words = np.frombuffer(raw, dtype=">u2")
    return ((words % 6400) + 0x3404).astype(">u4").tobytes()


# Small repeated message blocks share their deterministic expansion. Large tails are transient.
cached_block_bytes = lru_cache(maxsize=1024)(block_bytes)


def prompt_bytes(seeds, spans):
    return b"".join(
        (cached_block_bytes if size <= 16384 else block_bytes)(seeds[index], size)
        for index, size in spans
    )


def expand_prompt(seeds, row):
    import numpy as np

    data = prompt_bytes(seeds, row["token_spans"])
    if hashlib.sha256(data).hexdigest() != row["prompt_sha256"]:
        raise ValueError(f"Token digest mismatch for {row['id']}")
    return np.frombuffer(data, dtype=">u4").tolist()
