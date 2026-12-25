#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=$(mktemp -d)
cfg=${SST_ROOT:?Set SST_ROOT to the SST installation prefix}/bin/sst-config
g++ $("$cfg" --ELEMENT_CXXFLAGS) -std=c++17 -O2 -fPIC -shared "$here/probe.cc" "$here/write_probe.cc" "$here/updates.cc" \
    $("$cfg" --ELEMENT_LDFLAGS) -o "$out/libvictimtest.so"
export SST_LIB_PATH="$out:$SST_ROOT/lib/sst-elements-library${SST_LIB_PATH:+:$SST_LIB_PATH}"
timeout 45 "$SST_ROOT/bin/sst" "$here/updates.py" | tee "$out/updates.log"
grep -q 'PASS two-slice live policy' "$out/updates.log"
if env -u TEST_ALLOCATE timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" >"$out/missing.log" 2>&1; then
    echo "An SLC without write_allocate_mode was accepted" >&2
    exit 1
fi
grep -q 'Missing required SLC write_allocate_mode' "$out/missing.log"
echo "PASS missing SLC mode rejection"
export TEST_ALLOCATE=fetch_on_write
TEST_CPU_ENDPOINT=0 timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" | tee "$out/results.log"
grep -q 'PASS Exclusive StandardMem' "$out/results.log"
TEST_CPU_ENDPOINT=1 timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" | tee "$out/endpoint.log"
grep -q 'PASS functional endpoint' "$out/endpoint.log"
TEST_MIXED=1 timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" | tee "$out/mixed.log"
grep -q 'PASS mixed replacement' "$out/mixed.log"
if TEST_MIXED=2 timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" >"$out/invalid.log" 2>&1; then
    echo "An invalid requester crossed the physical split" >&2
    exit 1
fi
grep -q 'requester/window mismatch' "$out/invalid.log"
echo "PASS mixed window rejection"
for replacement in lru srrip brrip drrip; do
    TEST_POLICY=1 TEST_REPLACEMENT="$replacement" timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" | tee "$out/$replacement.log"
    grep -q 'PASS stream policies' "$out/$replacement.log"
done
if TEST_POLICY=2 timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" >"$out/unknown.log" 2>&1; then
    echo "An unconfigured stream hit a resident line" >&2
    exit 1
fi
grep -q 'Missing policy for stream 99' "$out/unknown.log"
echo "PASS missing policy rejection on hit"
TEST_POLICY=3 timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" | tee "$out/duel.log"
grep -q 'PASS DRRIP leader' "$out/duel.log"
for hardware in fetch_on_write lazy_fetch_on_read write_validate; do
    for mode in all dirty_only full_line_only never; do
        for path in endpoint exclusive mixed; do
            endpoint=0 mixed=0
            if [[ $path == endpoint ]]; then endpoint=1; fi
            if [[ $path == mixed ]]; then mixed=1; fi
            log="$out/$hardware-$mode-$path.log"
            TEST_ALLOCATE="$hardware" TEST_WRITE="$mode" TEST_CPU_ENDPOINT="$endpoint" TEST_MIXED="$mixed" \
                timeout 45 "$SST_ROOT/bin/sst" "$here/probe.py" | tee "$log"
            grep -q "PASS $hardware $mode" "$log"
        done
    done
done
