// Distributed under the SST Elements license.
#pragma once
#include <cstdint>
#include <fstream>
#include <iterator>
#include <map>
#include <algorithm>
#include <array>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace DataStream {
using RequesterId = uint16_t;
using DataStreamId = uint16_t;

// Requester zero denotes untagged upstream traffic. Tagged stream zero always bypasses the SLC.
struct StreamTag {
    RequesterId requester = 0;
    DataStreamId stream = 0;
    uint32_t key() const { return (uint32_t(requester) << 16) | stream; }
};
struct StreamPolicy {
    // Empty mask means all ways. Explicit masks are little-endian vectors of bits.
    std::vector<bool> ways;
    uint64_t quota;
    uint8_t priority;
    bool read, write;
    enum Victim { Always, DirtyOnly, Never } victim = Always;

    bool permits(size_t way) const {
        return ways.empty() || (way < ways.size() && ways[way]);
    }
};

class RegionTable {
    struct Range { uint64_t end; DataStreamId stream; };
    std::map<uint64_t, Range> ranges;
public:
    void add(uint64_t start, uint64_t size, DataStreamId stream) {
        if (!size || (start | size) % 64 || size > UINT64_MAX - start)
            throw std::invalid_argument("Stream range must be nonempty, 64 B aligned and nonwrapping");
        auto next = ranges.lower_bound(start);
        if ((next != ranges.end() && next->first < start + size) ||
            (next != ranges.begin() && std::prev(next)->second.end > start))
            throw std::invalid_argument("Overlapping physical stream ranges");
        ranges.emplace(start, Range{start + size, stream});
    }
    DataStreamId match(uint64_t address, DataStreamId fallback = 0) const {
        auto it = ranges.upper_bound(address);
        if (it == ranges.begin()) return fallback;
        const auto& range = std::prev(it)->second;
        return address < range.end ? range.stream : fallback;
    }
};

// One immutable policy per global stream ID. Requester IDs only select mappings.
class Config {
    static uint64_t number(const std::string& token, uint64_t limit) {
        if (token.empty() || token.front() < '0' || token.front() > '9')
            throw std::invalid_argument("Unsigned integer required");
        size_t end = 0;
        auto value = std::stoull(token, &end, token.substr(0,2) == "0x" ? 16 : 10);
        if (value > limit || end != token.size()) throw std::invalid_argument("Invalid stream field: " + token);
        return value;
    }
    static bool allocate(const std::string& value) {
        if (value == "never") return false;
        if (value == "always") return true;
        throw std::invalid_argument("Expected always or never");
    }
    static std::vector<bool> bitmap(const std::string& value) {
        if (value == "all") return {};
        std::vector<bool> bits;
        if (value.size() > 2 && value.substr(0,2) == "0x") {
            for (size_t i = value.size(); i > 2; --i) {
                auto digit = number("0x" + value.substr(i-1,1), 15);
                for (int j = 0; j < 4; ++j) bits.push_back((digit >> j) & 1);
            }
        } else {
            auto v = number(value, UINT64_MAX);
            do { bits.push_back(v & 1); v >>= 1; } while (v);
        }
        while (bits.size() > 1 && !bits.back()) bits.pop_back();
        return bits;
    }
public:
    std::map<DataStreamId, StreamPolicy> policies;
    std::map<RequesterId, RegionTable> regions;
    std::map<std::string, DataStreamId> mapping;
    bool custom = false;

    const StreamPolicy& policy(DataStreamId id) const {
        auto it = policies.find(id);
        if (it == policies.end())
            throw std::invalid_argument("Missing policy for stream " + std::to_string(id));
        return it->second;
    }
    void validate(uint64_t ways, uint64_t lines) const {
        for (const auto& entry : policies) {
            const auto& p = entry.second;
            if (p.ways.size() > ways || (p.quota != UINT64_MAX && p.quota > lines))
                throw std::invalid_argument("Mask or quota exceeds SLC geometry for stream " + std::to_string(entry.first));
        }
    }
    DataStreamId mapped(const std::string& role) const {
        auto it = mapping.find(role);
        return it == mapping.end() ? 0 : it->second;
    }
    explicit Config(const std::string& text = {}) : custom(!text.empty()) {
        if (!custom) {
            // Explicit policies for the built-in CPU and MobileNet presets only.
            for (DataStreamId id : {1,3,4,5,6})
                policies.emplace(id, StreamPolicy{{}, UINT64_MAX, 128, true, true});
            mapping["cpu_default"] = 1;
            return;
        }
        std::istringstream input(text);
        std::string line;
        bool version = false;
        std::set<DataStreamId> used;
        while (std::getline(input,line)) {
            std::istringstream fields(line.substr(0,line.find('#')));
            std::vector<std::string> f{std::istream_iterator<std::string>(fields), {}};
            if (f.empty()) continue;
            if (!version && f.size()==2 && f[0]=="version" && f[1]=="2") {
                version = true;
                continue;
            }
            if (!version) throw std::invalid_argument("Expected version 2 stream configuration");
            if (f[0]=="stream" && (f.size()==7 || f.size()==8)) {
                auto id = number(f[1], UINT16_MAX);
                std::map<std::string,std::string> args;
                for (size_t i=2; i<f.size(); ++i) {
                    auto pos = f[i].find('=');
                    if (pos==std::string::npos || !args.emplace(f[i].substr(0,pos),f[i].substr(pos+1)).second)
                        throw std::invalid_argument("Invalid or duplicate stream field");
                }
                for (auto key : {"ways","quota","priority","read","write"})
                    if (!args.count(key)) throw std::invalid_argument(std::string("Missing ") + key);
                StreamPolicy p{bitmap(args["ways"]),
                    args["quota"]=="max" ? UINT64_MAX : number(args["quota"], UINT64_MAX-1),
                    uint8_t(number(args["priority"],255)),allocate(args["read"]),allocate(args["write"])};
                if (args.size()==6) {
                    if (args["victim"]=="dirty_only") p.victim=StreamPolicy::DirtyOnly;
                    else if (args["victim"]=="never") p.victim=StreamPolicy::Never;
                    else if (args["victim"]!="always") throw std::invalid_argument("Unknown stream option or victim policy");
                }
                if (!id || !policies.emplace(id,p).second) throw std::invalid_argument("Stream zero or duplicate policy");
            } else if (f[0]=="range" && f.size()==5) {
                auto id=number(f[4],UINT16_MAX);
                auto req=number(f[1],UINT16_MAX);
                if (!req) throw std::invalid_argument("Reserved requester zero");
                regions[req].add(number(f[2],UINT64_MAX),number(f[3],UINT64_MAX),id);
                used.insert(id);
            } else if ((f[0]=="cpu_default" && f.size()==2) || (f[0]=="npu" && f.size()==3)) {
                const auto& key=f[f.size()-2];
                if (f[0]=="npu" && key!="weight" && key!="activation" && key!="input" && key!="output" && key!="other")
                    throw std::invalid_argument("Unknown NPU role");
                auto id=number(f.back(),UINT16_MAX);
                if (!mapping.emplace(key,id).second) throw std::invalid_argument("Duplicate stream mapping");
                used.insert(id);
            } else throw std::invalid_argument("Invalid stream record: " + line);
        }
        if (!version) throw std::invalid_argument("Missing version 2");
        for (auto id : used) if (id) policy(id);
    }
};

struct Counters {
    uint64_t requests=0, bytes=0, bypass=0, bypass_bytes=0, completed=0, drops=0;
    uint64_t hits=0, misses=0, allocations=0, evictions=0, resident=0, writebacks=0;
    uint64_t read_bytes=0, write_bytes=0;
    uint64_t peak=0, quotaDenied=0, wayDenied=0, priorityDenied=0;
    void issue(uint64_t size, bool skip) {
        ++requests;
        bytes += size;
        if (skip) { ++bypass; bypass_bytes += size; }
    }
};

class Ledger {
    std::map<uint32_t, Counters> entries;
public:
    // One logical SLC per worker. All slices charge a way immediately on
    // reservation (including outstanding fills), then release exactly once.
    std::map<DataStreamId,uint64_t> occupied, peak;
    std::map<std::pair<DataStreamId,DataStreamId>,uint64_t> displacements;
    Counters& operator[](StreamTag tag) { return entries[tag.key()]; }
    void allocate(StreamTag& owner, StreamTag tag) {
        if (owner.requester || !tag.requester) return;
        if (!tag.stream) throw std::logic_error("Bypass cannot own a line");
        owner = tag;
        auto count = ++occupied[tag.stream];
        peak[tag.stream] = std::max(peak[tag.stream], count);
        auto& s = (*this)[tag];
        ++s.allocations;
        ++s.resident;
        s.peak = std::max(s.peak, s.resident);
    }
    void release(StreamTag& owner, bool eviction) {
        if (!owner.requester) return;
        auto& s = (*this)[owner];
        if (!s.resident) throw std::logic_error("Unbalanced stream occupancy");
        --s.resident;
        if (!occupied.at(owner.stream)) throw std::logic_error("Unbalanced SLC quota");
        --occupied.at(owner.stream);
        if (eviction) ++s.evictions;
        owner = {};
    }
    void save(RequesterId requester, const std::string& path) const {
        std::ofstream out(path);
        out.exceptions(std::ios::failbit | std::ios::badbit);
        out << "requester,stream,requests,bytes,bypass_requests,bypass_bytes,completed,clean_drops,"
               "hits,misses,allocations,evictions,resident_lines,dirty_writebacks,controller_read_bytes,controller_write_bytes,peak_resident_lines,quota_denied,way_mask_denied,priority_denied\n";
        for (const auto& item : entries) {
            if ((item.first >> 16) != requester) continue;
            const auto& s = item.second;
            if (s.requests != s.completed) throw std::logic_error("Unbalanced stream responses");
            out << requester << ',' << uint16_t(item.first) << ',' << s.requests << ',' << s.bytes
                << ',' << s.bypass << ',' << s.bypass_bytes << ',' << s.completed << ',' << s.drops
                << ',' << s.hits << ',' << s.misses << ',' << s.allocations << ',' << s.evictions
                << ',' << s.resident << ',' << s.writebacks << ',' << s.read_bytes << ',' << s.write_bytes << ',' << s.peak << ','
                << s.quotaDenied << ',' << s.wayDenied << ',' << s.priorityDenied << '\n';
        }
        out.close();
        const auto dir = path.substr(0, path.find_last_of('/')+1);
        std::ofstream matrix(dir+"stream-evictions.csv"), usage(dir+"stream-occupancy.csv");
        matrix.exceptions(std::ios::failbit | std::ios::badbit);
        usage.exceptions(std::ios::failbit | std::ios::badbit);
        matrix << "incoming,evicted,lines\n";
        for (const auto& row : displacements)
            matrix << row.first.first << ',' << row.first.second << ',' << row.second << '\n';
        usage << "stream,resident_lines,peak_resident_lines\n";
        for (const auto& row : peak)
            usage << row.first << ',' << occupied.at(row.first) << ',' << row.second << '\n';
    }
};

// One simulation worker. The virtual accessor keeps plugins on the element's ledger.
inline Ledger& ledger() { static Ledger value; return value; }
struct Port {
    virtual Ledger& streams() = 0;
    virtual ~Port() = default;
};
struct Metadata {
    StreamTag tag;
    explicit Metadata(StreamTag value) : tag(value) {}
    virtual ~Metadata() = default;
};
template<class T> struct Tagged : T, Metadata {
    template<class... Args>
    Tagged(StreamTag tag, Args&&... args) : T(std::forward<Args>(args)...), Metadata(tag) {}
};

// Endpoint wrappers leave the StandardMem flags, thread IDs and addresses intact.
template<class Memory> struct Requests {
    using Base = typename Memory::Request;
    struct Read : Tagged<typename Memory::Read> {
        using Tagged<typename Memory::Read>::Tagged;
        Base* makeResponse() override {
            return new Tagged<typename Memory::ReadResp>(this->tag, this, std::vector<uint8_t>(this->size));
        }
    };
    struct Write : Tagged<typename Memory::Write> {
        using Tagged<typename Memory::Write>::Tagged;
        Base* makeResponse() override { return new Tagged<typename Memory::WriteResp>(this->tag, this); }
    };
    struct Flush : Tagged<typename Memory::FlushAddr> {
        using Tagged<typename Memory::FlushAddr>::Tagged;
        Base* makeResponse() override { return new Tagged<typename Memory::FlushResp>(this->tag, this); }
    };
};
} // namespace DataStream
