# Refreshing SSD residency on reuse

An object recomputed by an application may already exist on SSD. Skipping
its write saves I/O, but does not count as an SSD read. Applications can use
`batch_probe_key(keys, "RefreshDisk")` before a write to mark the existing
primary SSD copies as recently used without reading or rewriting their data.

## Requirements and enablement

Use the bucket backend with `MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY=lru`.
FIFO and other backends do not use this refresh hint. Deploy a Mooncake
master, Python binding and SSD holders that support this mode before enabling
it. The RPC and its `GrantLeasePolicy` fields are unchanged; an older binding
or master can reject the new policy.

The sglang integration opts in with
`extra_config["refresh_disk_on_put_exists"] = true` (default `false`). It uses
RefreshDisk only for write-before-exists checks. Read-side existence probes
retain their existing behavior. When disabled, write checks also retain the
ordinary `batch_is_exist` path.

A direct Python call is:

```python
states = store.batch_probe_key(keys, "RefreshDisk")
# 1: readable, 0: missing; negative results preserve the normal error codes.
# Only states equal to 1 should skip the application write.
```

RefreshDisk grants the same read lease as `batch_is_exist`, including the
existing group-lease behavior. It ignores `candidate_size`; the `none` and
`LastHitOnly` modes keep their existing semantics. A failed refresh enqueue
does not change the existence result. Backup-only objects can still return
1, but their backup copies are not refreshed by this policy.

## Delivery and eviction

The master sends a hint through the SSD holder's existing offload mailbox.
Hints for the same tenant/key coalesce while queued; an actual offload takes
priority over a queued hint. The holder consumes hints on its next heartbeat
and updates the bucket's LRU time. Every object in that bucket shares the
updated time, so use disjoint buckets when comparing refreshed and control
objects in a test.

Delivery is asynchronous and best effort. Full mailboxes, departing holders,
and objects already evicted before the hint arrives can lose a refresh.
The call does not acknowledge a successful SSD refresh or guarantee that the
object will remain cached. It does not restore missing data or schedule a
replacement write. A slow offload round can delay the next heartbeat and thus
the hint. No disk bytes are read or written for a successful hint itself.

## DRAM eviction refresh

The separate master flag `--refresh_disk_on_evict=true` refreshes an existing
primary SSD copy when its DRAM copy is reclaimed after qualifying reuse.
`--offload_on_evict_if_missing=true` can also offload a missing SSD copy at
that point. Both flags default off and preserve eager put-time offload;
they have no effect when HA OpLog selects the logged eviction path.

The eviction reuse heuristic requires the recorded lease deadline to be later
than the put start plus the read lease TTL and 11 minutes. This filters early
background offload/backup reads; it is not an eleven-minute delay after
reclamation. RefreshDisk is an explicit application hint and does not use
that heuristic. It works independently of those two eviction flags.
