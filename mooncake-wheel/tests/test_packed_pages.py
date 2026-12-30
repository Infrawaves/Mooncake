"""CPU tests of the packed-page protocol. No native Store is needed."""

import ctypes
import hashlib
import unittest
from unittest.mock import Mock

from mooncake.packed_pages import PackedPages


def hashes(text):
    # A letter stands for a complete logical page.
    return [
        hashlib.sha256(text[:i].encode()).hexdigest() for i in range(1, len(text) + 1)
    ]


class MemoryStore:
    """In-memory transport with the same pointer and range contract as RealClient."""

    def __init__(self):
        self.objects = {}
        self.writes = 0
        self.probes = []
        self.leased = set()
        self.sessions = set()
        self.fail = set()

    def batch_probe_packed_pages(self, keys):
        for i, key in enumerate(keys):
            if key not in self.objects:
                # Match whole fields, down to the tag, layout and first page.
                wanted = key.split(":")
                for end in range(len(wanted), 2, -1):
                    for candidate in self.objects:
                        if candidate.split(":")[:end] == wanted[:end]:
                            self.leased.add(candidate)
                            return [str(i), candidate]
                return [str(i)]
            self.leased.add(key)
        return [str(len(keys))]

    def batch_probe_key(self, keys, policy="none"):
        self.probes.append((policy, list(keys)))
        if policy == "RefreshDisk":
            self.leased.update(k for k in keys if k in self.objects)
        return [int(k in self.objects) for k in keys]

    def batch_put_from_multi_buffers(self, keys, ptrs, sizes, config=None):
        status = []
        for key, p, lengths in zip(keys, ptrs, sizes, strict=True):
            if key not in self.fail:
                self.writes += 1
                self.objects.setdefault(
                    key,
                    b"".join(
                        ctypes.string_at(a, n) for a, n in zip(p, lengths, strict=True)
                    ),
                )
            status.append(0)  # also models an uncommitted, duplicate PutStart
        return status

    def batch_get_session_start(self, keys):
        self.sessions.update(k for k in keys if k in self.objects)
        self.leased.update(self.sessions)
        return [0 if k in self.sessions else -1 for k in keys]

    def batch_get_into_multi_buffer_ranges(self, keys, ptrs, sizes, offsets):
        out = []
        for k, ps, ns, starts in zip(keys, ptrs, sizes, offsets, strict=True):
            assert k in self.sessions
            total = 0
            for p, n, off in zip(ps, ns, starts, strict=True):
                part = self.objects[k][off : off + n]
                ctypes.memmove(p, part, len(part))
                total += len(part)
            out.append(total)
        return out

    def batch_get_session_end(self, keys):
        self.sessions.difference_update(keys)
        return 0


class TestPackedPages(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.client = PackedPages(self.store, "flash-1214", (9, 3, 7, 5), width=4)

    def buffers(self, text, fill):
        allocations = [
            [
                ctypes.create_string_buffer(bytes([ord(c) + j if fill else 0]) * n, n)
                for j, n in enumerate(self.client.sizes)
            ]
            for c in text
        ]
        self.addCleanup(allocations.clear)
        return allocations, [[ctypes.addressof(b) for b in row] for row in allocations]

    def save(self, text):
        _, ptrs = self.buffers(text, True)
        return self.client.put(hashes(text), ptrs)

    def check_read(self, text, start, end):
        h = hashes(text)
        dev = start % self.client.width
        plan = self.client.probe(h[start:], h[start - dev : start])
        self.assertEqual(len(plan), end - start)
        dest, ptrs = self.buffers(text, False)
        hits = self.client.get(plan, h[start:], ptrs[start:])
        self.assertEqual(hits, end - start)
        self.assertFalse(self.store.sessions)
        for i, row in enumerate(dest):
            for j, b in enumerate(row):
                expected = ord(text[i]) + j if start <= i < end else 0
                self.assertEqual(b.raw, bytes([expected]) * len(b))

    def test_default_width_packs_pairs_and_a_short_tail(self):
        self.client = PackedPages(self.store, "flash-1214", self.client.sizes)
        self.assertEqual(self.client.width, 2)
        self.assertTrue(self.client.prefix.startswith("sglp2v1:"))
        self.assertEqual(self.save("ABC"), [True] * 3)
        a, b, c = hashes("ABC")
        self.assertEqual(
            set(self.store.objects),
            {self.client.prefix + a + ":" + b, self.client.prefix + c},
        )
        self.check_read("ABC", 1, 3)

    def test_width_validation_and_four_page_key_compatibility(self):
        layout = hashlib.sha256(b'["flash-1214",[9,3,7,5]]').hexdigest()
        self.assertEqual(self.client.width, 4)
        self.assertEqual(self.client.prefix, f"sglp4v1:{layout}:")
        for width in (2, 4, 32):
            client = PackedPages(
                self.store, "flash-1214", self.client.sizes, width=width
            )
            self.assertEqual(client.prefix, f"sglp{width}v1:{layout}:")
            self.assertEqual(client.width, width)
        for width in (False, True, 1, 33, 128, 4.0, "4", None):
            with self.subTest(width=width), self.assertRaisesRegex(ValueError, "width"):
                PackedPages(self.store, "flash-1214", self.client.sizes, width=width)

    def test_all_widths_across_batches_and_branches(self):
        # 257 is prime, so every supported width ends in a short object.
        text = "ABCD" * 64 + "A"
        h = hashes(text)
        _, ptrs = self.buffers(text, True)
        for width in range(2, 33):
            with self.subTest(width=width):
                self.store = MemoryStore()
                self.client = PackedPages(
                    self.store, "flash-1214", self.client.sizes, width=width
                )
                expected = {
                    self.client.prefix + ":".join(h[i : i + width])
                    for i in range(0, len(h), width)
                }
                batch = 128 // width * width
                for start in range(0, len(text), batch):
                    span = slice(start, start + batch)
                    self.assertEqual(
                        self.client.put(h[span], ptrs[span]), [True] * len(h[span])
                    )
                self.assertEqual(set(self.store.objects), expected)
                self.assertTrue(all(self.save(text)))
                self.assertEqual(self.store.writes, len(expected))
                self.check_read(text + "Z", width - 1, len(text))
                self.check_read(text, len(text) - 1, len(text))
                fork = text[: width - 1] + "X"
                self.assertTrue(all(self.save(fork)))
                self.check_read(fork, 1, width)
                self.check_read(text[: width - 1] + "Y", 1, width - 1)

    def test_longest_branch_with_local_leading_pages(self):
        for text in ("AB", "ABXY", "ABCD"):
            self.save(text)
        h = hashes("ABCZ")
        best = self.client._key(hashes("ABCD"))
        plan = self.client.probe(h[2:], leading=h[:2])
        self.assertEqual(list(plan), [h[2]])
        self.assertEqual((plan[h[2]].key, plan[h[2]].index), (best, 2))
        self.assertEqual(self.store.leased, {best})
        self.check_read("ABCZ", 2, 3)
        # The Master never sees the local skip. It leases the returned key
        # even when the client already holds every matching page.
        self.store.leased.clear()
        self.assertEqual(self.client.probe(h[3:], leading=h[:3]), {})
        self.assertEqual(self.store.leased, {best})

    def test_probe_leases_exact_prefix_and_one_tied_branch_only(self):
        h = hashes("ABCDEFXYQRST")
        for text in ("ABCDEFXYQRST", "ABCDEF", "ABCDEFGH", "ABCDEZ"):
            self.save(text)
        # Remove the second object, leaving a later exact object beyond the gap.
        del self.store.objects[self.client._key(h[4:8])]
        plan = self.client.probe(h)
        self.assertEqual(list(plan), h[:6])
        winner = plan[h[4]].key
        self.assertIn(
            winner,
            (self.client._key(h[4:6]), self.client._key(hashes("ABCDEFGH")[4:])),
        )
        self.assertEqual(self.store.leased, {self.client._key(h[:4]), winner})

    def test_invalid_or_multiple_candidates_preserve_only_the_exact_prefix(self):
        client = PackedPages(self.store, "flash-1214", self.client.sizes, width=3)
        h = hashes("ABCDEFG")
        good = client._key(h[3:5])
        for candidates in (
            [client.prefix + ":".join(h[3:])],  # wider than this namespace
            [self.client._key(h[3:5])],  # foreign width
            [client._key(h[:2])],  # wrong head
            [good + ":"],  # empty trailing digest
            [good + ":" + "X" * 64],  # bad suffix after two matching pages
            [good, client._key(h[3:4])],  # legacy multi-candidate reply
        ):
            with self.subTest(candidates=candidates):
                self.store.batch_probe_packed_pages = Mock(
                    return_value=["1", *candidates]
                )
                self.assertEqual(list(client.probe(h[:6])), h[:3])
        self.store.batch_probe_packed_pages = lambda keys: ["1", good]
        plan = client.probe(h[:6])
        self.assertEqual([plan[d].key for d in h[3:5]], [good, good])
        with self.assertRaises(ValueError):
            client.probe(h[3:], h[:3])

    def test_offsets_branches_and_immutable_tails(self):
        for text in ("A", "AB", "ABC", "ABCD", "ABXY", "ABCD123456"):
            self.assertTrue(all(self.save(text)))
        self.assertEqual(self.store.writes, 7)
        self.assertEqual(self.store.leased, set())
        self.check_read("ABCD123456", 0, 10)
        self.check_read("ABXY", 1, 4)
        self.check_read("ABCZE", 1, 3)
        self.check_read("ABQ", 0, 2)
        self.check_read("ABCD1234QQ", 5, 8)
        self.check_read("ABCD1", 4, 5)
        self.check_read("ABCD1234", 7, 8)

    def test_full_object_only_and_eviction(self):
        self.save("ABCD")
        self.save("ABXY")
        self.check_read("ABC", 1, 3)
        h = hashes("AB")
        plan = self.client.probe(h)
        del self.store.objects[plan[h[0]].key]
        _, ptrs = self.buffers("AB", False)
        self.assertEqual(self.client.get(plan, h, ptrs), 0)
        self.assertFalse(self.store.sessions)
        self.check_read("AB", 0, 2)
        self.check_read("ZZZ", 0, 0)

    def test_refresh_disk_only_on_exact_pre_put_probe(self):
        self.save("ABCDE")
        self.assertFalse(self.store.leased)
        self.store.probes.clear()
        h = hashes("ABCDEF")
        full, tail = self.client._key(h[:4]), self.client._key(h[4:])
        _, ptrs = self.buffers("ABCDEF", True)
        self.assertEqual(
            self.client.put(h, ptrs, refresh_disk_on_put_exists=True), [True] * 6
        )
        self.assertEqual(self.store.writes, 3)
        self.assertEqual(
            self.store.probes, [("RefreshDisk", [full, tail]), ("none", [tail])]
        )
        # Neither the older short E nor the newly committed EF was leased.
        self.assertEqual(self.store.leased, {full})
        # Read probes can lease E or EF but must never request RefreshDisk.
        self.store.probes.clear()
        plan = self.client.probe(hashes("ABCDEZ"))
        self.assertEqual(len(plan), 5)
        self.assertEqual(self.store.leased, {full, plan[h[4]].key})
        self.assertEqual(self.store.probes, [])
        self.store.leased.clear()
        self.assertEqual(
            self.client.put(h, ptrs, refresh_disk_on_put_exists=True), [True] * 6
        )
        self.assertEqual(self.store.probes, [("RefreshDisk", [full, tail])])
        self.assertEqual(self.store.leased, {full, tail})
        self.assertEqual(self.store.writes, 3)

    def test_refresh_disk_rejects_non_boolean(self):
        with self.assertRaisesRegex(ValueError, "refresh_disk_on_put_exists"):
            self.client.put([], [], refresh_disk_on_put_exists="false")
        self.assertEqual(self.store.probes, [])

    def test_partial_success_and_gap(self):
        failed = self.client._key(hashes("ABCDEFGH")[4:8])
        self.store.fail.add(failed)
        self.assertEqual(self.save("ABCDEFGHI"), [True] * 4 + [False] * 4 + [True])
        self.check_read("ABCDEFGHI", 0, 4)
        self.store.fail.clear()
        self.assertTrue(all(self.save("ABCDEFGHI")))
        self.assertEqual(self.store.writes, 3)
        self.check_read("ABCDEFGHI", 3, 9)

    def test_draining_batches_and_short_read(self):
        text = "X" * 268
        self.save(text)
        h = hashes(text)
        plan = self.client.probe(h)
        dest, ptrs = self.buffers(text, False)
        for i in (3, 131, 259):
            self.assertEqual(
                self.client.get(plan, h[i : i + 128], ptrs[i : i + 128]),
                len(h[i : i + 128]),
            )
        key = plan[h[4]].key
        self.store.objects[key] = self.store.objects[key][:-1]
        self.assertEqual(self.client.get(plan, h[:8], ptrs[:8]), 4)
        self.assertFalse(self.store.sessions)

    def test_layout_and_error_isolation(self):
        self.save("ABCD")
        for client in (
            PackedPages(self.store, "other", self.client.sizes, width=4),
            PackedPages(self.store, "flash-1214", (1, 2, 3), width=4),
        ):
            self.assertEqual(client.probe(hashes("ABCD")), {})
        self.store.batch_probe_key = lambda keys: [-1] * len(keys)
        self.assertFalse(any(self.save("ABXY")))
        self.assertEqual(self.store.writes, 1)
        with self.assertRaises(ValueError):
            self.client.probe(["bad"])
        self.store.batch_probe_packed_pages = lambda keys: []
        with self.assertRaises(RuntimeError):
            self.client.probe(hashes("AB"))


if __name__ == "__main__":
    unittest.main()
