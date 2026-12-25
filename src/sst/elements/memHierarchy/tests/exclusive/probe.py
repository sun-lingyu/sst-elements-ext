import os
import sst

sst.setProgramOption("timebase", "1ps")
policy = int(os.environ.get("TEST_POLICY", 0))
endpoint = bool(policy) or os.environ.get("TEST_CPU_ENDPOINT") == "1"

cpu = sst.Component("probe", "victimtest.Probe")
cpu.addParam("endpoint", endpoint)
cpu.addParam("policy", policy)
mixed = int(os.environ.get("TEST_MIXED", "0"))
cpu.addParam("mixed", mixed)
port = cpu.setSubComponent("memory", "memHierarchy.standardInterface")
cache = sst.Component("victims", "memHierarchy.Cache")
cache.addParams(
    dict(
        cache_type="inclusive" if endpoint else "exclusive",
        L1=int(endpoint),
        functional_cpu=endpoint,
        coherence_protocol="none",
        cache_frequency="1GHz",
        access_latency_cycles=3,
        cache_line_size=64,
        cache_size="256B",
        associativity=1,
        replacement_policy="lru",
        mshr_num_entries=2,
    )
)
if policy:
    cache.addParams(dict(
        stream_config="""version 3
partition 1 ways=1 quota=1
partition 2 ways=2 quota=1
partition 3 ways=0 quota=max
partition 4 ways=all quota=max
stream 65535 partition=4 priority=128 read=always write=always
stream 10 partition=1 priority=255 read=always write=always
stream 11 partition=1 priority=0 read=always write=always
stream 12 partition=3 priority=255 read=always write=always
stream 13 partition=2 priority=128 read=always write=always
stream 15 partition=2 priority=200 read=always write=never
stream 14 partition=4 priority=255 read=never write=never
""",
        cache_size="512B", associativity=2,
        replacement_policy=os.environ.get("TEST_REPLACEMENT", "drrip"),
    ))
else:
    cache.addParam("stream_config", "version 2\nstream 65535 ways=all quota=max priority=128 read=always write=always")
if policy == 3:
    cache.addParams(dict(drrip_leader_sets=1, brrip_throttle=65536, replacement_seed=1))
if mixed:
    cache.addParams(dict(cache_type="mixed", mixed_split=65536, L1=1))
ram = sst.Component("ram", "memHierarchy.MemController")
ram.addParams(
    dict(
        clock="1GHz",
        backing="malloc",
        backing_init_zero=True,
        exclusive_cpu=True,
        addr_range_end=(1 << 20) - 1,
    )
)
backend = ram.setSubComponent("backend", "memHierarchy.simpleMem")
backend.addParams(dict(mem_size="1MiB", access_time="80ns", request_width=64))
sst.Link("up").connect((port, "lowlink", "1ns"), (cache, "highlink", "1ns"))
sst.Link("down").connect((cache, "lowlink", "1ns"), (ram, "highlink", "1ns"))
