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
stream 1 partition=10 priority=128 read=always write=all
stream 4 partition=10 priority=96 read=always write=all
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

Each stream names one partition and has its own priority (0..255).
The optional admission fields default to `read=always write=all`.
Stream 0 has no partition. Version 2 still places each stream in a private
partition with the same ID. Both versions use the admission syntax below.
Built-in presets use one private partition per stream.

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

A positive ID looks up the whole set. Hits retain the allocating owner.
Writes are write-back on hits even when allocation is disabled. Exclusive
CPU hits transfer data and dirty responsibility to the upper cache.
Exclusive demand reads never allocate in the SLC. The NINE endpoint keeps
its copy on hits. Stream 0 bypasses lookup and allocation.

### Stream admission on a miss

`read=always` admits any read. `read=full_line_only` requires one aligned
request for exactly one line at the SLC input. Use the size of the fragment
after splitting at line boundaries, before expanding a lower-level fill.
Two half-line reads do not qualify. `read=never` admits no reads. The same
rule applies to demand and prefetch requests.

| write | Partial store | Whole store | Dirty writeback | Clean writeback |
| --- | --- | --- | --- | --- |
| `all` | yes | yes | yes | yes |
| `dirty_only` | yes | yes | yes | no |
| `full_line_only` | no | yes | yes | yes |
| `never` | no | no | no | no |

Writebacks in this table carry an entire line. CleanEvict notices without
data never allocate. All admissions still require a legal way, quota,
priority and protocol state. A denied store forwards its exact byte range.
Declined dirty writebacks continue to memory. Clean ones may be dropped.

### Hardware fill mode

Set the required cache parameter `write_allocate_mode` at startup.
There is no default. Missing and unknown modes are errors. All slices of the
logical SLC must agree. This setting affects admitted partial writes only.
An aligned whole-line store or a complete writeback supplies all bytes
and needs no old data.

* `fetch_on_write` fetches the old line and merges the store.
* `lazy_fetch_on_read` allocates immediately. Stores accumulate coverage.
  The first read while the line is incomplete fills the missing bytes,
  even if the requested bytes were already written.
* `write_validate` also allocates immediately. A read hits if every
  requested byte is valid. Otherwise it completes the line.

Once stores cover the line, neither deferred mode needs a fill. Reads
of missing bytes reuse the reserved way and quota. A fill preserves
written bytes and serializes subsequent accesses to the same line.
A dirty partial flush or eviction sends only contiguous valid byte spans.
A flush waits for all acknowledgements. Reaccess also waits for the drain.

### Migration

Replace ordinary `write=always` with `write=all` and explicitly set
`write_allocate_mode=fetch_on_write` on the SLC. Old whole-line timing can change because the old-data read disappears.
For CPU Exclusive map `victim=always`, `victim=dirty_only` and `victim=never`
to `write=all`, `write=dirty_only` and `write=never`. Remove `victim` and
`write_fetch`. One stream cannot independently disable ordinary stores
while accepting dirty writebacks or admit every store while rejecting
both writebacks. Use distinct stream IDs where mappings permit. Hardware
fill modes are invalid as stream fields or write values.

### Capacity and replacement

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

## Live updates

One SST worker owns one logical SLC. All slices consult one active policy
table. The update API requires tagged, non-posted StandardMem requests
on the same worker. It is available through the endpoint's existing port.

```cpp
auto& slc = dynamic_cast<DataStream::Port&>(*memory).streams();
slc.beginUpdate("partition 10 ways=0x3 quota=24\n"
                "stream 4 read=full_line_only write=dirty_only priority=192");
```

Call `slc.pollUpdate()` once per subsequent clock callback until it returns
true. Never spin inside an event handler. Use one control source at a time.
`slc.updating()` reports an outstanding batch and `slc.epoch()` counts
committed batches. `slc.config()` is the current snapshot. Look up policies
again after a commit. See the [two-slice test](../tests/exclusive/updates.cc).

* Each batch can contain one record per affected stream or partition.
  Omitted fields retain their values. Grammar and numeric limits follow
  the initial configuration. Invalid input raises an exception before
  closing the gate. No record from an invalid batch takes effect.
* Only existing positive IDs may be changed. The stream's partition,
  mappings, bypass, geometry and `write_allocate_mode` are fixed.
* New tagged submissions queue at StandardInterface in submission order.
  Existing requests, NACK retries, MSHRs, outgoing queues, partial drains
  and dirty writebacks continue to completion. The next successful poll
  switches all policies and quotas together and resumes queued requests.
* No update flushes or invalidates a line. Owners, dirty bytes, byte
  validity, occupancy and replacement history survive. Admissions affect
  future misses. Replacement looks up the owner's current priority.
  Excluded ways still hit. Above a reduced quota only same-partition
  recycling is allowed, subject to ways and priority. Other partitions
  may displace those lines. A zero quota disables even recycling.

For a timed experiment instantiate one optional SST component.

```python
updates = sst.Component("slc_updates", "memHierarchy.streamUpdates")
updates.addParam("schedule", '''at_ns 5000
partition 10 quota=0
stream 4 read=never
at_ns 20000
partition 10 quota=24 ways=0x3
stream 4 read=always priority=128
''')
```

Positive integer `at_ns` times must increase. The driver checks the
schedule at setup, polls at 1 ns intervals and serializes overlapping
deadlines. Each `SLC_UPDATE` line records the requested and actual
application times. The driver does not extend a workload for future
deadlines. The simulation must finish draining a started batch.

For applied updates `partition-updates.csv` records the incoming quota
(in lines) and actual occupancy and lifetime peak at each boundary.
The initial limit is in the hardware and stream files. Historical peaks
can exceed the current quota. Per-stream request counters are cumulative.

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
all three hardware modes, read and write admissions, partial drains,
refill races, missing policies on hits, quota sharing and DRRIP set dueling.
