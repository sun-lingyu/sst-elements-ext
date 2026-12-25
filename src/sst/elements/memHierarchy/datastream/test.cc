// Compile with C++17. No simulator headers required.
#include "stream.h"
#include <cassert>

using namespace DataStream;
static void reject(const std::string& text) {
    try { Config(text).validate(16,65536); }
    catch (const std::invalid_argument&) { return; }
    throw std::logic_error("Invalid record accepted: "+text);
}

int main() {
    const std::string prefix = "version 2\n";
    const auto base = prefix+"stream 65535 ways=0x8001 quota=2 priority=255 read=never write=all\n";
    Config c(base+"range 1 0x1000 128 65535\nrange 1 0x1080 64 0\nnpu input 65535\ncpu_default 65535");
    c.validate(16,65536);
    const auto& ranges = c.regions.at(1);
    assert(ranges.match(0xfff)==0 && ranges.match(0x1000)==65535);
    assert(ranges.match(0x107f)==65535 && ranges.match(0x1080,65535)==0);
    assert(ranges.match(0x10c0,65535)==65535);
    const auto& p = c.policy(c.mapped("input"));
    assert(p.read==ReadPolicy::Never && p.write==WritePolicy::All && p.priority==255 && p.partition==65535 && c.partition(p.partition).quota==2);
    const auto& part = c.partition(p.partition);
    assert(part.permits(15) && part.permits(0) && !part.permits(1) && !part.permits(16));
    Config wide(prefix+"stream 7 ways=0x10000000000000000 quota=0 priority=0 read=always write=never");
    wide.validate(128,128);
    assert(wide.partition(7).permits(64) && !wide.partition(7).permits(63));
    const StreamTag first{65535,65535}, second{1,65535};
    assert(first.key()==UINT32_MAX);
    Ledger l;
    l.configure(c,WriteAllocateMode::FetchOnWrite,16,65536);
    StreamTag a,b;
    l.allocate(a,first);
    l.allocate(a,second);
    assert(a.key()==first.key());
    l.allocate(b,second);
    assert(l.occupied.at(65535)==2 && l[first].peak==1 && l[second].peak==1);
    l.release(a,true);
    l.release(b,false);
    assert(l[first].evictions==1 && !l.occupied.at(65535) && l.peak.at(65535)==2);
    // V3 supports forward references. Each slice joins the same budget.
    const std::string v3 = "version 3\n";
    const auto specs = v3+
        "stream 1 partition=9 priority=0 read=always write=never\n"
        "stream 2 partition=9 priority=255 read=never write=all\n"
        "partition 9 quota=2 ways=0x1\n"
        "partition 8 ways=0x1 quota=0\n";
    Config shared(specs);
    shared.validate(16,65536);
    Ledger group;
    try { group.writeMode(); throw std::runtime_error("Unconfigured SLC mode accepted"); }
    catch (const std::logic_error&) {}
    group.configure(shared,WriteAllocateMode::FetchOnWrite,16,65536);
    group.allocate(a,{1,1});
    group.configure(shared,WriteAllocateMode::FetchOnWrite,16,65536);
    assert(!group.full(9) && group.full(8));
    group.allocate(b,{2,2});
    assert(group.full(9) && group.occupied.at(1)==1 && group.occupied.at(2)==1);
    group.release(b,false);
    assert(!group.full(9));
    group.release(a,true);
    // Stage atomically, preserve ownership and allow only neutral recycling.
    group.allocate(a,{1,1});
    group.allocate(b,{2,2});
    for (auto patch : {"stream 1 partition=8", "partition 9 quota=65537", "partition 9 ways=0x10000",
                       "stream 0 read=never","stream 1 write=always","stream 1 priority=256","stream 7 read=never",
                       "cpu_default 1","write_allocate_mode write_validate","partition 9 quota=1 quota=2"}) {
        try { group.beginUpdate(std::string("stream 2 priority=10\n")+patch); assert(false); }
        catch (const std::invalid_argument&) {}
        assert(!group.updating() && group.config().policy(2).priority==255);
    }
    group.issue();
    group.beginUpdate("partition 9 quota=1 ways=0x2\nstream 2 priority=1 read=always");
    assert(!group.pollUpdate() && group.epoch()==0);
    group.complete();
    assert(group.pollUpdate() && group.full(9) && group.epoch()==1);
    auto old = a;
    group.release(a,true);
    group.allocate(a,{1,2},old);
    assert(group.occupied.at(2)==2 && group.config().policy(2).priority==1);
    group.beginUpdate("partition 9 quota=0");
    assert(group.pollUpdate());
    group.release(a,true);
    try { group.allocate(a,{1,1},old); assert(false); } catch (const std::logic_error&) {}
    group.release(b,false);
    assert(group.full(9));
    reject(v3+"partition 0 ways=all quota=max");
    reject(v3+"partition 65536 ways=1 quota=max");
    reject(v3+"partition 1 ways=all quota=65537");
    reject(v3+"partition 1 ways=0x10000 quota=2");
    reject(v3+"partition 1 ways=all quota=max priority=1");
    reject(v3+"stream 1 partition=2 priority=1 read=never write=all");
    reject(v3+"stream 1 ways=all quota=max priority=1 read=never write=all");
    reject(specs+"partition 9 ways=1 quota=2");
    reject(specs+"stream 1 partition=8 priority=1 read=always write=all");
    reject(specs+"stream 3 partition=9 priority=1 read=always write=all ways=all");
    reject(specs+"stream 3 partition=9 priority=1 read=always write=all quota=2");
    reject(specs+"npu input 3");
    reject("policy 1 0 1");
    reject(prefix+"cpu_default 1");
    reject(prefix+"npu weight 1");
    reject(prefix+"range 1 0 64 1");
    reject(base+"range 1 0 64 0\nrange 1 0 64 0");
    reject(base+"range 1 0xffffffffffffffc0 64 0");
    reject(base+"range 1 1 64 0");
    reject(base+"range 1 0 0 0");
    reject(base+"range 0 0 64 0");
    reject(base+"npu input 65536");
    reject(base+"cpu_default 0\ncpu_default 65535");
    reject(base+base.substr(prefix.size()));
    for (const auto& spec : {"0 ways=all quota=max priority=1", "1 ways=0x10000 quota=max priority=0",
                             "1 ways=1 quota=65537 priority=0", "1 ways=1 quota=0 priority=256",
                             "1 ways=1 quota=0 priority=-1"})
        reject(prefix+"stream "+spec+" read=always write=never");
    reject(prefix+"stream 1 ways=all quota=0 priority=0 read=always write=maybe");
    const auto defaults = specs+"stream 3 partition=9 priority=42";
    const Config config(defaults);
    assert(config.policy(3).read==ReadPolicy::Always && config.policy(3).write==WritePolicy::All);
    Config limited(defaults+" read=full_line_only write=full_line_only");
    const auto& lim = limited.policy(3);
    assert(!lim.admitRead(false) && lim.admitRead(true));
    assert(!lim.admitWrite(false,false) && lim.admitWrite(true,false) && lim.admitWrite(true,true));
    assert(group.writeMode()==WriteAllocateMode::FetchOnWrite);
    bool rejected=false;
    try { group.configure(shared,writeAllocateMode("write_validate"),16,65536); }
    catch (const std::invalid_argument&) { rejected=true; }
    assert(rejected && group.writeMode()==WriteAllocateMode::FetchOnWrite);
    rejected=false;
    try { writeAllocateMode("all"); }
    catch (const std::invalid_argument&) { rejected=true; }
    assert(rejected);
    for (const auto& option : {"write=always", "read=all", "write=lazy_fetch_on_read", "write=write_validate",
                               "write=fetch_on_write", "write_allocate_mode=write_validate", "victim=never", "write_fetch=never", "read=dirty_only",
                               "write=all write=never", "write=unknown"})
        reject(defaults+" "+option);
}
