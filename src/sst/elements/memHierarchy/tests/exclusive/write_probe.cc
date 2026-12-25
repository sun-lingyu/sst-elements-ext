// Backed StandardMem regression for tagged NINE writes and CPU admissions.
#include <sst/core/sst_config.h>
#include <sst/core/component.h>
#include <sst/core/interfaces/stdMem.h>
#include "../../exclusive.h"
#include "../../datastream/stream.h"
#include <iostream>
#include <memory>

using namespace ExclusiveCPU;
using Mem = SST::Interfaces::StandardMem;
using Tagged = DataStream::Requests<Mem>;

class WriteProbe : public SST::Component {
    Mem* memory;
    Domain* domain;
    DataStream::Ledger* ledger;
    const DataStream::StreamTag tag{1, 1}, denied{1, 2}, whole{1, 3}, skip{1, 4};
    static constexpr Address A=4096, B=A+256, C=B+256, D=C+256, F=D+256, G=F+256;
    std::string mode, hardware;
    bool victims, deferred, validate, never, fullOnly;
    unsigned stage=0, replies=0;
    uint64_t reads=0, allocations=0;
    std::unordered_map<uint64_t, Bytes> expected;

    void check(bool ok) {
        if (!ok) throw std::runtime_error(hardware+" "+mode+" write probe failed after step "+std::to_string(stage));
    }
    void store(Address addr, size_t size, uint8_t value, uint32_t flags=0) {
        memory->send(new Tagged::Write(tag,addr,size,Bytes(size,value),false,flags));
    }
    void load(Address addr, Bytes bytes, DataStream::StreamTag stream={1,1}) {
        auto* req = new Tagged::Read(stream,addr,bytes.size(),victims ? Cpu : 0);
        expected.emplace(req->getID(),std::move(bytes));
        memory->send(req);
    }
    void flush(Address addr, bool invalidate) {
        memory->send(new Tagged::Flush(tag,addr,64,invalidate,1));
    }
    Bytes backed(Address addr) {
        Bytes data(64);
        domain->backing(addr,data.data(),64,false);
        return data;
    }
    void testAdmissions() {
        // A NINE upper-level writeback carries no exclusive ownership flag.
        auto& c=(*ledger)[tag];
        switch (stage++) {
        case 7:
            check(!c.resident);
            allocations=c.allocations;
            reads=c.read_bytes;
            store(B+64,64,55,Eviction);
            break;
        case 8:
            check(c.allocations==allocations+unsigned(!never && mode!="dirty_only"));
            flush(B+64,true);
            break;
        case 9:
            check(!c.resident);
            allocations=c.allocations;
            store(A,64,67,Eviction|Dirty);
            break;
        case 10:
            check(c.allocations==allocations+unsigned(!never));
            flush(A,true);
            break;
        case 11:
            check(c.read_bytes==reads && !c.resident && backed(A)==Bytes(64,67));
            // Two halves fetched separately cannot satisfy full_line_only.
            load(A,Bytes(32,67),whole);
            break;
        case 12:
            check(!(*ledger)[whole].allocations);
            load(A+32,Bytes(32,67),whole);
            break;
        case 13:
            check(!(*ledger)[whole].allocations);
            load(A,Bytes(64,67),whole);
            break;
        case 14:
            check((*ledger)[whole].allocations==1 && (*ledger)[whole].resident==1);
            memory->send(new Tagged::Write(skip,A+4,1,Bytes(1,8),false));
            break;
        case 15:
            load(A+4,Bytes(1,8),skip);
            break;
        case 16:
            check(!(*ledger)[skip].read_bytes && !(*ledger)[skip].write_bytes);
            load(B,Bytes(64,7),skip);
            break;
        case 17:
            check(!(*ledger)[skip].allocations && (*ledger)[skip].read_bytes==64);
            check((*ledger)[whole].resident==1);
            flush(A,true);
            break;
        case 18:
            check(backed(A)[4]==8 && !(*ledger)[whole].resident);
            memory->send(new Tagged::Write(denied,C+2,2,Bytes(2,51),false));
            break;
        default: check(false);
        }
    }
    void reply(Mem::Request* response) {
        std::unique_ptr<Mem::Request> guard(response);
        check(!response->getFail());
        auto read = dynamic_cast<Mem::ReadResp*>(response);
        if (read) {
            check(expected.at(read->getID())==read->data);
            expected.erase(read->getID());
        }
        auto& c=(*ledger)[tag];
        if (stage>=7 && stage<=18) { testAdmissions(); return; }
        if (victims) {
            switch (stage++) {
            case 0:
                check(bool(domain->resident(A)) == (!never && mode!="dirty_only"));
                check(!c.read_bytes);
                store(B,64,43,Cpu|Eviction|Dirty);
                break;
            case 1:
                check(bool(domain->resident(B)) == !never && !c.read_bytes);
                load(B,Bytes(64,43));
                break;
            default:
                check(read && bool(read->getFlag(DirtyResponse))==!never);
                check(!domain->resident(B) && !c.resident && domain->admissions.empty());
                check(domain->refusedDirty==unsigned(never));
                done();
            }
            return;
        }
        switch (stage++) {
        case 0: {
            const bool alloc = !never && !fullOnly;
            check(c.allocations==unsigned(alloc));
            check(c.read_bytes==((alloc && !deferred) ? 64u : 0u));
            check(c.write_bytes==(alloc ? 0u : 3u));
            Bytes snapshot(64);
            domain->functional(A,snapshot.data(),64,false);
            check(snapshot[3]==55 && snapshot[4]==91 && snapshot[7]==55);
            load(A+4,Bytes(3,91));
            break;
        }
        case 1: {
            check(c.read_bytes==(validate ? 0u : 64u));
            Bytes data(64,55);
            std::fill_n(data.begin()+4,3,91);
            load(A,data);
            break;
        }
        case 2:
            check(c.read_bytes==64 && c.allocations==1 && c.resident==1);
            store(A+7,1,88); // Write hits always stay write-back.
            break;
        case 3:
            check(backed(A)[7]==55);
            flush(A,true);
            break;
        case 4:
            check(!c.resident && backed(A)[7]==88 && backed(A)[4]==91);
            store(B,64,7);
            break;
        case 5:
            check(c.read_bytes==64 && c.resident==unsigned(!never));
            load(B,Bytes(64,7));
            break;
        case 6:
            check(c.read_bytes==(never ? 128u : 64u));
            flush(B,true);
            break;
        case 19:
            check((*ledger)[denied].allocations==0 && (*ledger)[denied].write_bytes==2);
            check(backed(C)[2]==51 && backed(C)[4]==55);
            if (!deferred) { done(); return; }
            reads=c.read_bytes;
            store(C+4,2,42);
            break;
        case 20:
            store(C+17,3,17);
            break;
        case 21:
            flush(C,false);
            break;
        case 22: {
            auto data=backed(C);
            check(data[2]==51 && data[4]==42 && data[17]==17 && data[16]==55);
            check(c.read_bytes==reads && c.resident==1);
            store(C+32,1,77);
            break;
        }
        case 23:
            flush(C,true);
            break;
        case 24:
            check(!c.resident && c.read_bytes==reads && backed(C)[32]==77 && backed(C)[33]==55);
            store(D+5,4,23);
            break;
        case 25:
            store(D+20,2,45);
            break;
        case 26:
            store(F,32,11); // Evict D with two dirty spans.
            break;
        case 27:
            store(F+32,32,12);
            break;
        case 28: {
            Bytes data(64,11);
            std::fill_n(data.begin()+32,32,12);
            load(F,data);
            break;
        }
        case 29: {
            check(c.read_bytes==reads);
            Bytes data(64,55);
            std::fill_n(data.begin()+5,4,23);
            std::fill_n(data.begin()+20,2,45);
            load(D,data); // Must wait for both span acknowledgements.
            break;
        }
        case 30:
            check(c.read_bytes==reads+64);
            store(G+9,2,44);
            break;
        case 31: {
            // One miss followed by a store and another load before refill.
            allocations=c.allocations;
            reads=c.read_bytes;
            Bytes data(64,55);
            data[9]=data[10]=44;
            load(G,data);
            store(G+2,1,99);
            data[2]=99;
            load(G,data);
            break;
        }
        case 32: case 33: case 34:
            if (++replies==3) {
                check(c.allocations==allocations && c.read_bytes==reads+64 && c.resident==1);
                flush(G,true);
            }
            break;
        default:
            check(backed(G)[2]==99 && backed(G)[10]==44 && backed(G)[11]==55 && !c.resident);
            done();
        }
    }
    void done() {
        check(expected.empty());
        std::cout<<"PASS "<<hardware<<" "<<mode<<(victims ? " victims" : " endpoint")<<std::endl;
        primaryComponentOKToEndSim();
    }
public:
    SST_ELI_REGISTER_COMPONENT(WriteProbe,"victimtest","WriteProbe",SST_ELI_ELEMENT_VERSION(1,0,0),
                               "Write miss data integrity",COMPONENT_CATEGORY_PROCESSOR)
    SST_ELI_DOCUMENT_SUBCOMPONENT_SLOTS({"memory","Memory","SST::Interfaces::StandardMem"})
    SST_ELI_DOCUMENT_PARAMS({"hardware","Hardware fill mode"},
                            {"mode","Write admission","all"},{"victims","CPU victims","false"})
    WriteProbe(SST::ComponentId_t id, SST::Params& params) : Component(id) {
        mode=params.find<std::string>("mode","all");
        hardware=params.find<std::string>("hardware");
        victims=params.find<bool>("victims",false);
        validate=hardware=="write_validate";
        deferred=(mode=="all" || mode=="dirty_only") && (validate || hardware=="lazy_fetch_on_read");
        validate=validate && deferred;
        fullOnly=mode=="full_line_only";
        never=mode=="never";
        memory=loadUserSubComponent<Mem>("memory",SST::ComponentInfo::SHARE_NONE,
            getTimeConverter("1ps"),new Mem::Handler<WriteProbe,&WriteProbe::reply>(this));
        ledger=&dynamic_cast<DataStream::Port&>(*memory).streams();
        domain=&dynamic_cast<Access&>(*memory).exclusiveDomain();
        registerAsPrimaryComponent();
        primaryComponentDoNotEndSim();
    }
    void init(unsigned phase) override { memory->init(phase); }
    void setup() override {
        memory->setup();
        check(ledger->writeMode()==DataStream::writeAllocateMode(hardware));
        Bytes bytes(64,55);
        for (Address addr : {A,B,B+64,C,D,F,G}) domain->backing(addr,bytes.data(),64,true);
        if (victims) store(A,64,55,Cpu|Eviction);
        else store(A+4,3,91);
    }
    void finish() override { memory->finish(); }
};
