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
    const auto base = prefix+"stream 65535 ways=0x8001 quota=2 priority=255 read=never write=always\n";
    Config c(base+"range 1 0x1000 128 65535\nrange 1 0x1080 64 0\nnpu input 65535\ncpu_default 65535");
    c.validate(16,65536);
    const auto& ranges = c.regions.at(1);
    assert(ranges.match(0xfff)==0 && ranges.match(0x1000)==65535);
    assert(ranges.match(0x107f)==65535 && ranges.match(0x1080,65535)==0);
    assert(ranges.match(0x10c0,65535)==65535);
    const auto& p = c.policy(c.mapped("input"));
    assert(!p.read && p.write && p.priority==255 && p.quota==2);
    assert(p.permits(15) && p.permits(0) && !p.permits(1) && !p.permits(16));
    Config wide(prefix+"stream 7 ways=0x10000000000000000 quota=0 priority=0 read=always write=never");
    wide.validate(128,128);
    assert(wide.policy(7).permits(64) && !wide.policy(7).permits(63));
    const StreamTag first{65535,65535}, second{1,65535};
    assert(first.key()==UINT32_MAX);
    Ledger l;
    StreamTag a,b;
    l.allocate(a,first);
    l.allocate(a,second);
    assert(a.key()==first.key());
    l.allocate(b,second);
    assert(l.occupied.at(65535)==2 && l[first].peak==1 && l[second].peak==1);
    l.release(a,true);
    l.release(b,false);
    assert(l[first].evictions==1 && !l.occupied.at(65535) && l.peak.at(65535)==2);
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
    reject(prefix+"stream 1 ways=all quota=0 priority=0 read=always");
}
