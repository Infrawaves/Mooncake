"""Packed Store objects for the SGLang buffer-only path.

The immutable key carries the layout fingerprint and up to `width` cumulative page
digests in order. The first digest identifies branches, the last one names
the endpoint. No separate metadata publication or cleanup RPC is needed.
"""

from __future__ import annotations

import hashlib
import json
import re
import threading
from dataclasses import dataclass
from typing import Sequence

WIDTH = 2
_DIGEST = re.compile("[0-9a-f]{64}")


@dataclass(frozen=True, slots=True)
class PageRef:
    key: str
    index: int  # zero-based position inside this object


class PackedPages:
    """One client per store. All offsets and status vectors use logical pages."""

    def __init__(
        self, store, namespace: str, sizes: Sequence[int], *, width: int = WIDTH
    ):
        if type(width) is not int or not 2 <= width <= 32:
            raise ValueError("packed page width must be an integer from 2 to 32")
        if not namespace or not sizes or any(size <= 0 for size in sizes):
            raise ValueError("packed pages need a namespace and positive buffer sizes")
        self.store = store
        self.width = width
        self.sizes = tuple(sizes)
        self.page_bytes = sum(sizes)
        layout = json.dumps([namespace, self.sizes], separators=(",", ":"))
        self.prefix = f"sglp{width}v1:{hashlib.sha256(layout.encode()).hexdigest()}:"
        # RealClient owns a single session per key. Serialize range operations
        # on this client so one request cannot close another request's session.
        self._session_lock = threading.Lock()

    def _key(self, hashes):
        if not 1 <= len(hashes) <= self.width or not all(
            _DIGEST.fullmatch(h) for h in hashes
        ):
            raise ValueError(f"expected 1..{self.width} lowercase SHA-256 page digests")
        return self.prefix + ":".join(hashes)

    def probe(
        self, hashes: Sequence[str], leading: Sequence[str] = ()
    ) -> dict[str, PageRef]:
        """Resolve a contiguous suffix. 'leading' is the already-local part
        of the first group, not an extra storage hit. The Master leases the
        exact prefix and the returned branch before local pages are skipped.
        """
        if not hashes:
            return {}
        skip = len(leading)
        if skip >= self.width:
            raise ValueError("invalid packed page alignment")
        chain = [*leading, *hashes]
        groups = [chain[i : i + self.width] for i in range(0, len(chain), self.width)]
        keys = [self._key(group) for group in groups]
        reply = self.store.batch_probe_packed_pages(keys)
        if not reply or not reply[0].isdigit():
            raise RuntimeError("packed page probe failed")
        exact = int(reply[0])
        if not 0 <= exact <= len(keys):
            raise RuntimeError("invalid packed page hit boundary")
        plan = {}
        for i in range(exact):
            for j, digest in enumerate(groups[i]):
                if i or j >= skip:
                    plan[digest] = PageRef(keys[i], j)

        if exact == len(keys) or len(reply) != 2:
            return plan

        # The Master selects one physical object. Map only complete matching
        # pages, including when a short request hits inside a longer object.
        key = reply[1]
        if not key.startswith(self.prefix):
            return plan
        parts = key[len(self.prefix) :].split(":", self.width)
        if len(parts) > self.width or not all(_DIGEST.fullmatch(h) for h in parts):
            return plan
        first = 0 if exact else skip
        for j, (wanted, stored) in enumerate(zip(groups[exact], parts)):
            if wanted != stored:
                break
            if j >= first:
                plan[wanted] = PageRef(key, j)
        return plan

    def _check_buffers(self, hashes, buffers):
        if len(hashes) != len(buffers) or any(
            len(row) != len(self.sizes) or not all(row) for row in buffers
        ):
            raise ValueError("one registered buffer per pool per page required")

    def put(
        self, hashes, buffers, config=None, *, refresh_disk_on_put_exists: bool = False
    ) -> list[bool]:
        """Write an aligned run, including any final short group. No append."""
        if not isinstance(refresh_disk_on_put_exists, bool):
            raise ValueError("refresh_disk_on_put_exists must be a boolean")
        self._check_buffers(hashes, buffers)
        if not hashes:
            return []
        starts = range(0, len(hashes), self.width)
        keys = [self._key(hashes[i : i + self.width]) for i in starts]
        # Only the exact physical objects of this write show reuse. Head
        # candidates and the post-PUT readability check never request leases.
        states = (
            self.store.batch_probe_key(keys, "RefreshDisk")
            if refresh_disk_on_put_exists
            else self.store.batch_probe_key(keys)
        )
        if len(states) != len(keys):
            raise RuntimeError("incomplete packed write probe")
        # Negative codes are errors, not evidence of a miss.
        success = [s == 1 for s in states]
        missing = [idx for idx, s in enumerate(states) if s == 0]
        if missing:
            put_keys = [keys[i] for i in missing]
            ptrs, sizes = [], []
            for i in missing:
                rows = buffers[i * self.width : (i + 1) * self.width]
                ptrs.append([ptr for row in rows for ptr in row])
                sizes.append(list(self.sizes) * len(rows))
            args = () if config is None else (config,)
            status = self.store.batch_put_from_multi_buffers(
                put_keys, ptrs, sizes, *args
            )
            # Concurrent PutStart can report ALREADY_EXISTS (normalized to
            # success by BatchPut) while the first writer is still in flight.
            ready = self.store.batch_probe_key(put_keys)
            for idx, code, readable in zip(missing, status, ready, strict=True):
                success[idx] = code == 0 and readable == 1
        return [success[i // self.width] for i in range(len(hashes))]

    def get(self, plan: dict[str, PageRef], hashes, buffers) -> int:
        """Scatter exactly the requested page intervals. Return a logical
        contiguous page count. A stale candidate or short read stops the hit.
        """
        self._check_buffers(hashes, buffers)
        if not hashes:
            return 0
        groups = {}
        for digest, row in zip(hashes, buffers):
            ref = plan.get(digest)
            if ref is None:
                break
            ptrs, sizes, offsets = groups.setdefault(ref.key, ([], [], []))
            pos = ref.index * self.page_bytes
            for ptr, size in zip(row, self.sizes):
                ptrs.append(ptr)
                sizes.append(size)
                offsets.append(pos)
                pos += size
        keys = list(groups)
        if not keys:
            return 0
        with self._session_lock:
            try:
                started = self.store.batch_get_session_start(keys)
                if len(started) != len(keys):
                    return 0
                count = next(
                    (i for i, code in enumerate(started) if code != 0), len(keys)
                )
                if count == 0:
                    return 0
                selected = keys[:count]
                ptrs, sizes, offsets = zip(*(groups[key] for key in selected))
                results = self.store.batch_get_into_multi_buffer_ranges(
                    selected, list(ptrs), list(sizes), list(offsets)
                )
                hit = 0
                for nbytes, lens in zip(results, sizes):
                    if nbytes != sum(lens):
                        break
                    hit += len(lens) // len(self.sizes)
                return hit
            finally:
                self.store.batch_get_session_end(keys)
