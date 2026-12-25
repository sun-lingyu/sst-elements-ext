# Per-stream metadata and accounting

Use `DataStream::Requests<StandardMem>::Read`, `Write` and `Flush` in place
of the corresponding endpoint request with an extra initial `StreamTag`
argument. StandardInterface copies both 16-bit fields onto MemEvent,
checks the original tag at completion and returns a tagged response.
No StandardMem flags, virtual addresses or instruction fields are repurposed.
Rebuild Elements and its users together after changing MemEvent layout.

Requester zero is reserved for untagged SST traffic. A tagged stream ID of
zero bypasses the SLC. Positive IDs (1..65535) are global. CPU requester 1
and NPU requester 2 may share a stream. Different streams may also share
one partition without sharing priority or allocation policy.

## Version 3 configuration

Set the cache's `stream_config` parameter and the endpoint mappings from
the same text. The device launchers do this with `--stream-config FILE`.

```text
version 3
# CPU and NPU input share a stream. Activations share only its partition.
partition 10 ways=0x3 quota=24
partition 20 ways=0x3 quota=128
stream 1 partition=10 priority=128 read=always write=always
stream 4 partition=10 priority=96 read=always write=always
stream 3 partition=20 priority=8 read=always write=never
cpu_default 1
npu activation 4
npu input 1
npu output 3
npu weight 3
```

A partition ID is a positive 16-bit integer. Its namespace is independent
of requester and stream IDs. Declare exactly one partition per referenced
ID, in any order. Only a partition takes `ways` and `quota`. The quota
applies to all member streams together, including every requester and
slice. Different partitions may overlap in ways. Neither the sum of
quotas nor the sum of mask widths reserves physical capacity.

Each stream names one partition and keeps its own priority, read, write
and optional victim policy. Stream 0 has no partition. A version 2 file
remains valid and creates a private partition with the same ID as each
stream. Built-in presets also use one private partition per stream.

Each positive ID needs one explicit stream record. Reject zero, duplicates,
unknown options and missing policies. Fields are unordered. Numbers accept
decimal and lowercase `0x` prefixes. Use `#` for comments. Custom mappings
replace the presets. Unmapped traffic bypasses. With no configuration the
built-in CPU ID is 1 and the NPU preset uses 3/4/5/6 for enabled roles
(weight, activation, input, output). All built-in policies allow all ways,
full capacity, priority 128 and allocation on reads, writes and victims.
Migrate old `policy REQUESTER ID BYPASS` records by mapping bypass traffic
to zero and defining a stream for each remaining distinct policy.

`range REQUESTER BASE SIZE ID` maps a nonempty, nonwrapping half-open
physical interval. CPU mappings require disjoint 64-byte aligned intervals.
NPU roles are weight, activation, input, output and other. Mixed lines bypass.

## Allocation and replacement

* A positive ID looks up the whole set. Hits retain the allocating owner.
  Read and write independently accept `always` or `never` for misses. A
  declined write forwards the exact bytes. Exclusive reads still promote
  hits and skip allocation on misses. Exclusive last-copy victims use
  `victim=always` (default), `dirty_only` or `never`. Declined dirty victims
  write back. Clean victims may be dropped.
* Bit 0 of `ways` permits way 0. Use `all`, zero or a bitmap within the
  associativity. Use hex for masks wider than 64 bits. Independently,
  `quota` is 0 through the total number of lines across all slices or
  `max`. Outstanding fills count from reservation. At quota, the target set must
  supply a victim from the same partition. Any member stream can supply
  that victim if its priority permits. Empty ways cannot grow a full
  partition. A zero quota permits no allocation.
* Priority is 0..255. A victim must have priority at most the incoming
  priority. Use the configured replacement policy on eligible ways only.
  A transient eligible line can cause a retry. No eligible way means
  service without allocation. Tagged atomic operations require allocation.
* Set `replacement_policy` to `srrip`, `brrip` or `drrip`. Hits reset RRPV.
  SRRIP inserts at max minus one. BRRIP inserts at max except for a
  1-in-`brrip_throttle` chance of max minus one (default 32). DRRIP uses
  evenly spaced leader sets in each slice and a shared saturating selector
  across slices. Leader allocations train the selector. Defaults are
  `rrpv_bits=2` (1..8), `drrip_leader_sets=32` per policy, capped to keep
  at least one follower, `drrip_psel_bits=10` (1..31) and
  `replacement_seed=1`. DRRIP needs at least three sets per slice.

## Accounting and tests

Use one logical SLC and one SST worker per process. Cross-rank aggregation
and live checkpoints of replacement or stream state are unsupported.
Per-requester CSV files add only peak resident lines and denials due to
quota, way mask and priority. The first failed constraint is counted once.
`stream-occupancy.csv` measures simultaneous usage per global ID across
requesters and slices. `partition-occupancy.csv` records resident and peak
lines per partition. Each peak measures simultaneous occupancy. Do not
sum individual peaks. `stream-evictions.csv`
contains nonzero incoming/evicted ID pairs including self-eviction.
Controller bytes are logical requests before backend burst splitting.

Run `c++ -std=c++17 -Wall -Wextra -Werror test.cc -o /tmp/stream-test && /tmp/stream-test`
here for parser and accounting checks. With SST_ROOT set, run
`../tests/exclusive/run.sh` for backed StandardMem probes including
partial writes, missing policies on hits, quota sharing and DRRIP set dueling.
