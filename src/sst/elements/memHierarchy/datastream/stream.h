// Distributed under the SST Elements license.
#pragma once
#include <cstdint>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <optional>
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
using PartitionId = uint16_t;

// Requester zero denotes untagged upstream traffic. Tagged stream zero always bypasses the SLC.
struct StreamTag {
    RequesterId requester = 0;
    DataStreamId stream = 0;
    uint32_t key() const { return (uint32_t(requester) << 16) | stream; }
};
struct Partition {
    // Empty means all ways. Bit zero selects way zero.
    std::vector<bool> ways;
    uint64_t quota;

    bool permits(size_t way) const {
        return ways.empty() || (way < ways.size() && ways[way]);
    }
};

enum class ReadPolicy { Always, FullLineOnly, Never };
enum class WritePolicy { All, DirtyOnly, FullLineOnly, Never };
enum class WriteAllocateMode { FetchOnWrite, LazyFetchOnRead, WriteValidate };

inline WriteAllocateMode writeAllocateMode(const std::string& value) {
    if (value=="fetch_on_write") return WriteAllocateMode::FetchOnWrite;
    if (value=="lazy_fetch_on_read") return WriteAllocateMode::LazyFetchOnRead;
    if (value=="write_validate") return WriteAllocateMode::WriteValidate;
    throw std::invalid_argument("Unknown SLC write_allocate_mode: " + value);
}

struct StreamPolicy {
    PartitionId partition;
    uint8_t priority;
    ReadPolicy read = ReadPolicy::Always;
    WritePolicy write = WritePolicy::All;

    bool admitRead(bool full) const {
        return read==ReadPolicy::Always || (full && read==ReadPolicy::FullLineOnly);
    }
    bool admitWrite(bool full, bool cleanWriteback) const {
        if (write == WritePolicy::Never) return false;
        if (write == WritePolicy::DirtyOnly && cleanWriteback) return false;
        return full || write != WritePolicy::FullLineOnly;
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

// One policy per global stream ID. Requester IDs only select mappings.
class Config {
    static uint64_t number(const std::string& token, uint64_t limit) {
        if (token.empty() || token.front() < '0' || token.front() > '9')
            throw std::invalid_argument("Unsigned integer required");
        size_t end = 0;
        auto value = std::stoull(token, &end, token.substr(0,2) == "0x" ? 16 : 10);
        if (value > limit || end != token.size()) throw std::invalid_argument("Invalid stream field: " + token);
        return value;
    }
    static ReadPolicy readPolicy(const std::string& value) {
        if (value=="always") return ReadPolicy::Always;
        if (value=="never") return ReadPolicy::Never;
        if (value=="full_line_only") return ReadPolicy::FullLineOnly;
        throw std::invalid_argument("Unknown stream read policy: " + value);
    }
    static WritePolicy writePolicy(const std::string& value) {
        if (value=="all") return WritePolicy::All;
        if (value=="never") return WritePolicy::Never;
        if (value=="dirty_only") return WritePolicy::DirtyOnly;
        if (value=="full_line_only") return WritePolicy::FullLineOnly;
        throw std::invalid_argument("Unknown stream write policy: " + value);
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
    std::map<PartitionId, Partition> partitions;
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
    const Partition& partition(PartitionId id) const {
        auto it = partitions.find(id);
        if (it == partitions.end())
            throw std::invalid_argument("Undefined partition " + std::to_string(id));
        return it->second;
    }
    void validate(uint64_t ways, uint64_t lines) const {
        for (const auto& entry : partitions) {
            const auto& p = entry.second;
            if (p.ways.size() > ways || (p.quota != UINT64_MAX && p.quota > lines))
                throw std::invalid_argument("Mask or quota exceeds SLC geometry for partition " + std::to_string(entry.first));
        }
    }
    DataStreamId mapped(const std::string& role) const {
        auto it = mapping.find(role);
        return it == mapping.end() ? 0 : it->second;
    }
    // Patch a private copy. Omitted fields retain their previous values.
    // Only the original configuration may create IDs or change mappings.
    Config updated(const std::string& batch) const {
        Config next = *this;
        std::istringstream input(batch);
        std::string line;
        std::set<std::pair<std::string,uint16_t>> changed;
        while (std::getline(input,line)) {
            std::istringstream fields(line.substr(0,line.find('#')));
            std::string kind, token;
            if (!(fields >> kind)) continue;
            if ((kind!="stream" && kind!="partition") || !(fields >> token))
                throw std::invalid_argument("Expected stream or partition update: "+line);
            const auto id = uint16_t(number(token,UINT16_MAX));
            if (!id || !changed.emplace(kind,id).second)
                throw std::invalid_argument("Reserved or duplicate update ID: "+line);
            if (kind=="stream") policy(id);
            else partition(id);
            std::set<std::string> seen;
            while (fields >> token) {
                const auto pos = token.find('=');
                const auto key = token.substr(0,pos);
                if (pos==std::string::npos || !seen.insert(key).second)
                    throw std::invalid_argument("Invalid or duplicate update field: "+token);
                const auto value = token.substr(pos+1);
                if (kind=="stream") {
                    auto& p = next.policies.at(id);
                    if (key=="priority") p.priority = uint8_t(number(value,255));
                    else if (key=="read") p.read = readPolicy(value);
                    else if (key=="write") p.write = writePolicy(value);
                    else throw std::invalid_argument("Immutable or unknown stream field: "+key);
                } else {
                    auto& p = next.partitions.at(id);
                    if (key=="ways") p.ways = bitmap(value);
                    else if (key=="quota") p.quota = value=="max" ? UINT64_MAX : number(value,UINT64_MAX-1);
                    else throw std::invalid_argument("Unknown partition field: "+key);
                }
            }
            if (seen.empty()) throw std::invalid_argument("Empty policy record: "+line);
        }
        if (changed.empty()) throw std::invalid_argument("Empty SLC update");
        return next;
    }
    explicit Config(const std::string& text = {}) : custom(!text.empty()) {
        if (!custom) {
            // Explicit policies for the built-in CPU and MobileNet presets only.
            for (DataStreamId id : {1,3,4,5,6}) {
                partitions.emplace(id, Partition{{}, UINT64_MAX});
                policies.emplace(id, StreamPolicy{id, 128});
            }
            mapping["cpu_default"] = 1;
            return;
        }
        std::istringstream input(text);
        std::string line;
        unsigned version = 0;
        std::set<DataStreamId> used;
        while (std::getline(input,line)) {
            std::istringstream fields(line.substr(0,line.find('#')));
            std::vector<std::string> f{std::istream_iterator<std::string>(fields), {}};
            if (f.empty()) continue;
            if (!version) {
                if (f.size()!=2 || f[0]!="version" || (f[1]!="2" && f[1]!="3"))
                    throw std::invalid_argument("Expected stream configuration version 2 or 3");
                version = f[1]=="2" ? 2 : 3;
                continue;
            }
            if (f[0]=="stream" || (version==3 && f[0]=="partition")) {
                if (f.size()<2) throw std::invalid_argument("Missing " + f[0] + " ID");
                const auto id = static_cast<uint16_t>(number(f[1], UINT16_MAX));
                if (!id) throw std::invalid_argument("Reserved " + f[0] + " ID zero");
                std::map<std::string,std::string> args;
                for (size_t i=2; i<f.size(); ++i) {
                    auto pos = f[i].find('=');
                    if (pos==std::string::npos || !args.emplace(f[i].substr(0,pos),f[i].substr(pos+1)).second)
                        throw std::invalid_argument("Invalid or duplicate field: " + f[i]);
                }
                auto take = [&](const std::string& name) {
                    auto it = args.find(name);
                    if (it==args.end()) throw std::invalid_argument("Missing " + name + " in " + line);
                    auto value = it->second;
                    args.erase(it);
                    return value;
                };
                // In version 2 each stream implicitly owns a private partition.
                if (f[0]=="partition" || version==2) {
                    const auto quota = take("quota");
                    Partition part{bitmap(take("ways")), quota=="max" ? UINT64_MAX : number(quota,UINT64_MAX-1)};
                    if (!partitions.emplace(id,std::move(part)).second)
                        throw std::invalid_argument("Duplicate partition " + f[1]);
                }
                if (f[0]=="stream") {
                    const auto pid = version==2 ? id : PartitionId(number(take("partition"),UINT16_MAX));
                    StreamPolicy p{pid, uint8_t(number(take("priority"),255))};
                    if (args.count("read")) p.read = readPolicy(take("read"));
                    if (args.count("write")) p.write = writePolicy(take("write"));
                    if (!policies.emplace(id,p).second)
                        throw std::invalid_argument("Duplicate stream " + f[1]);
                }
                if (!args.empty()) throw std::invalid_argument("Unexpected " + args.begin()->first + " in " + line);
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
        if (!version) throw std::invalid_argument("Missing stream configuration version");
        for (const auto& item : policies) partition(item.second.partition);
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
    std::optional<WriteAllocateMode> mode;
    std::map<uint32_t, Counters> entries;
    Config current;
    std::optional<Config> pending;
    uint64_t ways = 0, capacity = 0, outstanding = 0, generation = 0;
    bool posted = false;
    std::vector<std::function<bool()>> idle;
    std::vector<std::function<void()>> held;
    struct Usage {
        uint64_t resident = 0, peak = 0;
    };
    struct Snapshot {
        uint64_t epoch;
        PartitionId id;
        uint64_t quota, resident, peak;
    };
    std::vector<Snapshot> history;
    std::map<PartitionId, Usage> partitions;
public:
    // One logical SLC per worker. All slices charge a way immediately on
    // reservation (including outstanding fills), then release exactly once.
    std::map<DataStreamId,uint64_t> occupied, peak;
    std::map<std::pair<DataStreamId,DataStreamId>,uint64_t> displacements;
    Counters& operator[](StreamTag tag) { return entries[tag.key()]; }
    WriteAllocateMode writeMode() const {
        if (!mode) throw std::logic_error("Missing required SLC write_allocate_mode");
        return *mode;
    }
    void configure(const Config& config, WriteAllocateMode requested, uint64_t width, uint64_t lines) {
        config.validate(width,lines);
        if (mode) {
            if (*mode != requested)
                throw std::invalid_argument("Inconsistent write_allocate_mode across SLC slices");
            if (ways!=width || capacity!=lines || current.partitions.size()!=config.partitions.size() ||
                current.policies.size()!=config.policies.size())
                throw std::invalid_argument("Inconsistent SLC geometry or IDs across slices");
            for (const auto& item : config.partitions) {
                const auto& p = current.partition(item.first);
                if (p.quota!=item.second.quota || p.ways!=item.second.ways)
                    throw std::invalid_argument("Inconsistent partition policy across slices");
            }
            for (const auto& item : config.policies) {
                const auto& p = current.policy(item.first);
                const auto& q = item.second;
                if (p.partition!=q.partition || p.priority!=q.priority || p.read!=q.read || p.write!=q.write)
                    throw std::invalid_argument("Inconsistent stream policy across slices");
            }
            return;
        }
        current = config;
        mode = requested;
        ways = width;
        capacity = lines;
        for (const auto& item : config.partitions) partitions.emplace(item.first,Usage{});
    }
    const Config& config() const { return current; }
    uint64_t epoch() const { return generation; }
    void watchSlice(std::function<bool()> check) { idle.push_back(std::move(check)); }
    void issue() { ++outstanding; }
    void complete() {
        if (!outstanding) throw std::logic_error("Unbalanced SLC transaction");
        --outstanding;
    }
    void notePosted() { posted = true; }
    bool updating() const { return pending.has_value(); }
    void defer(std::function<void()> send) { held.push_back(std::move(send)); }
    Config checkUpdate(const std::string& batch) const {
        if (!mode || pending || posted)
            throw std::logic_error("SLC update requires a configured, non-posted, idle control port");
        auto next = current.updated(batch);
        next.validate(ways,capacity);
        return next;
    }
    void beginUpdate(const std::string& batch) {
        pending.emplace(checkUpdate(batch));
    }
    // Call from the simulation worker, never wait inside an event handler.
    bool pollUpdate() {
        if (!pending) throw std::logic_error("No SLC policy update in progress");
        if (outstanding) return false;
        for (const auto& check : idle) if (!check()) return false;
        history.reserve(history.size()+partitions.size());
        for (const auto& item : partitions) {
            const auto quota = pending->partition(item.first).quota;
            history.push_back({generation+1,item.first,std::min(capacity,quota),
                               item.second.resident,item.second.peak});
        }
        current.policies.swap(pending->policies);
        current.partitions.swap(pending->partitions);
        pending.reset();
        ++generation;
        // The gate opens only after every lookup and quota uses the new snapshot.
        std::vector<std::function<void()>> resume;
        resume.swap(held);
        for (auto& send : resume) send();
        return true;
    }
    bool full(PartitionId id) const {
        return partitions.at(id).resident >= current.partition(id).quota;
    }
    void allocate(StreamTag& owner, StreamTag tag, StreamTag replaced = {}) {
        if (owner.requester || !tag.requester) return;
        if (!tag.stream) throw std::logic_error("Bypass cannot own a line");
        const auto pid = current.policy(tag.stream).partition;
        auto& part = partitions.at(pid);
        const auto quota = current.partition(pid).quota;
        // The immediately preceding release may have left us above a reduced
        // quota. Only replacement of that same partition may restore its slot.
        if (!quota || (part.resident>=quota &&
            (!replaced.requester || current.policy(replaced.stream).partition!=pid)))
            throw std::logic_error("Partition quota exceeded");
        ++part.resident;
        part.peak = std::max(part.peak, part.resident);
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
        auto& part = partitions.at(current.policy(owner.stream).partition);
        if (!part.resident) throw std::logic_error("Unbalanced partition occupancy");
        --part.resident;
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
        if (!history.empty()) {
            std::ofstream updates(dir+"partition-updates.csv");
            updates.exceptions(std::ios::failbit | std::ios::badbit);
            updates << "epoch,partition,quota,resident_lines,peak_resident_lines\n";
            for (const auto& row : history)
                updates << row.epoch << ',' << row.id << ',' << row.quota << ',' << row.resident << ',' << row.peak << '\n';
        }
        std::ofstream parts(dir+"partition-occupancy.csv");
        parts.exceptions(std::ios::failbit | std::ios::badbit);
        parts << "partition,resident_lines,peak_resident_lines\n";
        for (const auto& row : partitions)
            parts << row.first << ',' << row.second.resident << ',' << row.second.peak << '\n';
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
