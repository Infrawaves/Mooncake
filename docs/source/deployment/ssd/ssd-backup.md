# SSD Backup

## Overview

With SSD offload, an object whose DRAM copy has been evicted lives only on the
local SSD of the client that offloaded it. If that client or its host fails,
the object is lost until it is written again.

SSD backup keeps a second SSD copy of each offloaded object on a client on a
**different host**. When a read from the primary fails with a transport
error, the reader retries the same key from its backup in the same call, and
marks the failed endpoint as suspect for a short time so later reads of its
keys go to their backups directly.

SSD backup is **off by default**. With both switches unset, no backup
scheduling, backup I/O, or read fallback runs. A few shared code paths still
execute lightweight bookkeeping on all clients (tracking registering buckets
and pending-eviction keys during bucket commit, and routing `batch_get_into*`
through `ReadWithBackupFallback` before its disabled fast path).

It builds on [SSD Offload](ssd-offload); configure and verify offload first.

## Requirements

- SSD offload is enabled (`--enable_offload=true` on the master, a local disk
  path on every Real Client).
- Eager offload: the master offloads at put time, not on eviction
  (`offload_on_evict` off, the default). Backups are queued when an object is
  queued for offload.
- HA OpLog is off. Backup registrations are not written to the OpLog; if both
  are enabled the master logs an error and disables SSD backup.
- At least two hosts with SSD offload clients. A backup is never placed on
  the primary's host.
- The same Mooncake version on the master and on all clients (see
  [Upgrade order](#upgrade-order)).

## Enabling

There are two independent switches.

| Variable | Where | Effect |
|---|---|---|
| `MC_SSD_BACKUP_ENABLE=1` | master and every SSD offload client | The master schedules backup batches; clients write and serve backups |
| `MC_SSD_BACKUP_READ_FALLBACK=1` | every reader (Real Client) | Failed reads are retried from the backup; failed endpoints are marked suspect |

`MC_SSD_BACKUP_READ_FALLBACK` is off unless it is exactly `1`. Enable it
together with `MC_SSD_BACKUP_ENABLE`.

## Capacity

Backups are stored in each holder's SSD next to its own primaries and count
against the same disk.

| Variable | Default | Meaning |
|---|---|---|
| `MC_SSD_BACKUP_CAPACITY_BYTES` | 2 × the client's DRAM segment (SSD limit / 8 if unknown) | Pinned backup bytes a client may hold; clamped to half of its SSD limit. The SSD limit is the smaller positive value of `MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE` (the logical quota eviction enforces, default 90% of the disk) and `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES` |
| `MC_SSD_BACKUP_PIN_HIGH_RATIO` / `MC_SSD_BACKUP_PIN_LOW_RATIO` | 0.95 / 0.90 | When pinned backups reach the high ratio of the capacity, the holder demotes backups until it is below the low ratio |

The capacity limits **pinned** backups only. A demoted backup is unpinned
and becomes ordinary evictable cache: it still occupies SSD space, and still
serves reads, until the normal eviction policy removes it. Total SSD use by
backups can therefore exceed `MC_SSD_BACKUP_CAPACITY_BYTES`.

The separate `MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES` limit is not used
to derive this pin cap. If it is lower than the limits above, configure
`MC_SSD_BACKUP_CAPACITY_BYTES` explicitly to leave room for primary writes.

Backup buckets do not survive a client restart: the master drops a client's
backups when it goes away, and the client deletes them at startup.

## Tuning

Defaults are suitable for most deployments.

| Variable | Default | Meaning |
|---|---|---|
| `MC_SSD_BACKUP_BATCH_KEYS` / `MC_SSD_BACKUP_BATCH_BYTES` | 500 / 256 MiB | A backup batch is sent when it reaches either limit |
| `MC_SSD_BACKUP_BATCH_MAX_AGE_MS` | 10000 | A partial batch is sent after this age |
| `MC_SSD_BACKUP_TASK_TIMEOUT_MS` | 30000 | A batch the holder received and did not acknowledge within this time has its reservation released and counts as unconfirmed |
| `MC_SSD_BACKUP_DEFER_MAX_AGE_MS` | 600000 | Maximum age of a queued or deferred batch, preserved across reassignment; 0 disables deferred waiting |
| `MC_SSD_BACKUP_MAX_INFLIGHT_BYTES` | 2 GiB | Unacknowledged backup bytes per holder |
| `MC_SSD_BACKUP_READ_CHUNK_BYTES` | 1 MiB | A holder pulls a batch's source data in chunks of this size, so backup reads do not block foreground transfers on the same connection |
| `MC_SSD_BACKUP_SUSPECT_TTL_MS` | 15000 | How long each RealClient instance bypasses a suspect endpoint when a readable backup is available; 0 disables the bypass |
| `MC_SSD_BACKUP_MAX_REFRESHES_PER_HEARTBEAT` | 50000 | Backup LRU refresh hints sent to a holder per heartbeat; queued hints for the same tenant/key coalesce. The rest wait for a later heartbeat, up to 200000 hints per holder; excess hints are dropped and counted |
| `MC_SSD_BACKUP_MAX_WRITE_BPS` | 0 (unlimited) | Backup write rate limit per holder (see the note below) |

A holder takes new batches with a backup heartbeat that it sends between
rounds of work, so a busy holder can go quiet for a while. When the master
has not received its backup heartbeat for 30 seconds, it stops assigning
new batches to that holder and attempts to reassign batches not yet handed
out. The holder stays registered; a fresh heartbeat makes it eligible again
subject to capacity, placement and cooldown checks.

Before reassignment, both heartbeat and client-removal paths release expired
reservations and waiting work. Reassigned batches retain their original age
and placement constraints. Waiting limits and age limits still apply;
missing sources, no eligible host, expiry or queue overflow can drop work.

When the client is removed through offboarding or SSD unmount, outstanding
batches already handed to it count as lost. Delivered batches that exceed
`MC_SSD_BACKUP_TASK_TIMEOUT_MS` count as unconfirmed instead
(`master_ssd_backup_unconfirmed_objects_total`): a late completion can still
register them. Slow reads, writes, staging waits or rate limits can still
cause these delivered-task timeouts and cooldowns. Checks run on backup
heartbeats and client removal, rather than on an exact timer.

## Cost

Measured on a single-node, three-host test setup (1 MiB objects, SSD:DRAM =
5:1, TCP loopback), compared with the same workload without SSD backup:

- SSD writes are about twice as large: every object is written on its
  primary and on its backup holder.
- With a steady write load, successful reads and misses are close to
  `replica_num=2`.
- After the cache fills and the load becomes read-mostly, backups occupy SSD
  space that would otherwise hold more primaries, so fewer objects stay
  cached. Lower `MC_SSD_BACKUP_CAPACITY_BYTES` if this matters more than
  coverage.
- Master CPU is about 10% higher during sustained load.
- During a write burst, batches wait for busy holders instead of being
  dropped; objects written in the burst may have no backup for tens of
  seconds.

## Upgrade order

1. Deploy the new version to the master and all clients with both switches
   unset.
2. Set `MC_SSD_BACKUP_ENABLE=1` on the master and the SSD offload clients and
   restart them.
3. Set `MC_SSD_BACKUP_READ_FALLBACK=1` on the readers.

To disable, unset the switches in the reverse order. Existing backups are
dropped when their holders restart.

## Limitations

- One backup per object.
- **Master restart / failover without OpLog or snapshot:** clients re-register
  primary buckets only (`BucketScan` skips backup buckets), so existing backups
  are not restored after a master restart.
- **Re-protection coverage:**
  - *Holder lost:* objects that still have a readable DRAM copy are re-queued
    for a backup attempt on another host; objects that live only on their
    primary SSD are not backfilled from SSD.
  - *Holder restarted:* backup buckets are deleted on startup (`Init()`), so a
    holder restart behaves like losing that holder (preserving and
    re-registering backups across restarts is left for a follow-up).
  - *Object cold (SSD-only):* once a demoted backup is evicted by the holder's
    LRU, an SSD-only object stays without a backup while it remains cold.
  - *Object hot again:* promotion from primary SSD back to DRAM queues a new
    backup when none is registered. Promotion from a backup when the primary
    is gone queues a primary SSD write and a new backup on another host.
  - *No eligible holder:* a repair attempt can be dropped if no suitable host
    exists. A later holder restart does not rescan all unprotected keys;
    re-protection depends on a later put or qualifying promotion. The DRAM
    source must remain readable until the backup worker reads it.
  - *Backup eviction:* when a backup is removed, the master requests a
    replacement from readable DRAM if no suitable backup remains. This
    attempt excludes the previous holder and its host. If the host is
    unknown or no eligible target exists, the attempt is dropped. Demoting
    a bucket or removing only a primary SSD copy does not trigger repair.
- Reads fail over to the backup only after the transport reports the failure
  of the primary; the first reads after a host failure can take a few
  seconds.
- A same-size `Upsert` of an object whose only copies are on SSD fails with
  `NO_AVAILABLE_HANDLE` and leaves the object unreadable until it is written
  again (as without SSD backup); with SSD backup enabled the backup is dropped
  as well.
