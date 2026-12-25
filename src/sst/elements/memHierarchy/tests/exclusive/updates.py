import sst

sst.setProgramOption("timebase", "1ps")
cpu = sst.Component("driver", "victimtest.UpdateProbe")
for i in range(2):
    port = cpu.setSubComponent("memory", "memHierarchy.standardInterface", i)
    cache = sst.Component(f"slice{i}", "memHierarchy.Cache")
    cache.addParams(dict(
        cache_type="inclusive", L1=1, coherence_protocol="none",
        cache_frequency="1GHz", access_latency_cycles=3, cache_line_size=64,
        cache_size="256B", associativity=2, mshr_num_entries=2,
        slice_id=i, num_cache_slices=2, write_allocate_mode="write_validate",
        stream_config="""version 3
partition 9 ways=1 quota=2
partition 10 ways=all quota=4
stream 3 partition=10 priority=255
stream 1 partition=9 priority=1
stream 2 partition=9 priority=100
""",
    ))
    ram = sst.Component(f"ram{i}", "memHierarchy.MemController")
    ram.addParams(dict(clock="1GHz", backing="malloc", backing_init_zero=True,
                       addr_range_end=(1 << 20) - 1))
    backend = ram.setSubComponent("backend", "memHierarchy.simpleMem")
    backend.addParams(dict(mem_size="1MiB", access_time="80ns", request_width=64))
    sst.Link(f"up{i}").connect((port, "lowlink", "1ns"), (cache, "highlink", "1ns"))
    sst.Link(f"down{i}").connect((cache, "lowlink", "1ns"), (ram, "highlink", "1ns"))
