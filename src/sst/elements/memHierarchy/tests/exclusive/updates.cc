// Two independent StandardMem inputs share one SLC policy boundary.
#include <sst/core/sst_config.h>
#include <sst/core/component.h>
#include <sst/core/interfaces/stdMem.h>
#include "../../datastream/stream.h"
#include <iostream>
#include <memory>

class UpdateProbe : public SST::Component {
    using Mem = SST::Interfaces::StandardMem;
    using Tagged = DataStream::Requests<Mem>;
    using Bytes = std::vector<uint8_t>;
    using Tag = DataStream::StreamTag;
    Mem* ports[2];
    DataStream::Ledger* ledger;
    const Tag one{1,1}, two{2,2}, three{2,3};
    static constexpr uint64_t A=4096, B=A+64, C=A+512, D=B+512, E=C+512, F=D+512;
    unsigned stage=0, responses=0, countdown=0;
    std::map<uint64_t, Bytes> expected;

    void check(bool ok) {
        if (!ok) throw std::logic_error("Update probe failed at "+std::to_string(stage));
    }
    void store(Tag tag, uint64_t addr, size_t count, uint8_t value) {
        ports[(addr/64)%2]->send(new Tagged::Write(tag,addr,count,Bytes(count,value),false));
    }
    void load(Tag tag, uint64_t addr, Bytes data) {
        auto* op = new Tagged::Read(tag,addr,data.size());
        expected.emplace(op->getID(),std::move(data));
        ports[(addr/64)%2]->send(op);
    }
    bool progress(SST::Cycle_t cycle) {
        if (cycle>4000) throw std::logic_error("SLC update timed out");
        if (countdown && !--countdown) {
            // F is waiting on its 80 ns memory read. New traffic must wait.
            ledger->beginUpdate("stream 3 read=never");
            check(!ledger->pollUpdate());
            load(three,F+512,Bytes(64,0));
        }
        if (ledger->updating()) ledger->pollUpdate();
        return false;
    }
    void reply(Mem::Request* req) {
        std::unique_ptr<Mem::Request> guard(req);
        check(!req->getFail());
        auto& a=(*ledger)[one];
        auto& b=(*ledger)[two];
        auto* read=dynamic_cast<Mem::ReadResp*>(req);
        if (read) {
            check(expected.at(read->getID())==read->data);
            expected.erase(read->getID());
        }
        switch (stage) {
        case 0:
            if (!read) check(ledger->epoch()==0);
            else check(ledger->epoch()==1);
            if (++responses<4) return;
            check(a.resident==2 && a.peak==2 && !a.read_bytes && !a.write_bytes && !a.writebacks);
            // Existing owners immediately use their raised priority.
            store(two,C,64,10);
            break;
        case 1:
            check(!b.allocations && b.priorityDenied==1 && b.write_bytes==64);
            load(one,D,Bytes(64,0));
            break;
        case 2:
            check(a.read_bytes==64 && a.allocations==2);
            store(one,D,64,20);
            break;
        case 3:
            check(a.write_bytes==64 && a.resident==2);
            ledger->beginUpdate("partition 9 quota=0\nstream 1 priority=100");
            store(two,C,64,11);
            break;
        case 4:
            check(ledger->epoch()==2 && b.quotaDenied==1 && b.write_bytes==128 && !b.allocations);
            load(one,B+3,Bytes(2,8));
            break;
        case 5:
            check(a.read_bytes==64 && a.resident==2 && !a.writebacks);
            ledger->beginUpdate("partition 9 quota=1");
            store(two,C,64,12); // Equal priority. Recycle A above the new quota.
            break;
        case 6:
            check(a.resident==1 && b.resident==1 && a.writebacks==1);
            ledger->beginUpdate("partition 9 ways=0x2 quota=4\nstream 1 read=full_line_only write=all");
            check(!ledger->pollUpdate()); // Partial eviction still in flight.
            {
                Bytes data(64,0);
                data[3]=data[4]=7;
                load(one,A,data);
            }
            break;
        case 7:
            check(a.resident==2 && a.allocations==3 && a.write_bytes==66);
            // B is dirty on excluded way 0. Read and update only its valid bytes.
            load(one,B+3,Bytes(2,8));
            break;
        case 8:
            check(a.read_bytes==128 && !b.writebacks);
            store(one,B+3,2,23);
            break;
        case 9:
            check(a.write_bytes==66);
            ledger->beginUpdate("partition 9 ways=0 quota=4");
            store(two,D,64,27);
            break;
        case 10:
            check(b.wayDenied==1 && b.resident==1);
            try {
                ledger->beginUpdate("partition 9 quota=0\nstream 1 partition=2");
                check(false);
            } catch (const std::invalid_argument&) {}
            check(!ledger->updating() && ledger->config().partition(9).quota==4 && ledger->epoch()==5);
            ledger->beginUpdate("partition 9 ways=all quota=4\nstream 2 write=all");
            store(two,D,64,28);
            break;
        case 11:
            check(b.resident==2 && a.resident==2 && !b.writebacks && a.writebacks==1);
            load(one,B+3,Bytes(2,23));
            break;
        case 12:
            check(a.read_bytes==128 && a.write_bytes==66 && expected.empty());
            check(ledger->epoch()==6 && ledger->full(9));
            ledger->beginUpdate("partition 9 quota=1");
            store(three,E,64,31);
            break;
        case 13:
            check(a.resident+b.resident==3 && ledger->full(9));
            load(three,F,Bytes(64,0));
            countdown=15;
            break;
        case 14:
            check(!countdown && ledger->epoch()==7 && ledger->updating());
            check(a.resident+b.resident==2 && (*ledger)[three].resident==2);
            break;
        case 15:
            check(ledger->epoch()==8 && !ledger->updating() && expected.empty());
            check((*ledger)[three].allocations==2 && (*ledger)[three].read_bytes==128);
            std::cout<<"PASS two-slice live policy updates and retained dirty bytes"<<std::endl;
            primaryComponentOKToEndSim();
            break;
        default: check(false);
        }
        ++stage;
    }
public:
    SST_ELI_REGISTER_COMPONENT(UpdateProbe,"victimtest","UpdateProbe",SST_ELI_ELEMENT_VERSION(1,0,0),
                               "Live policy checks",COMPONENT_CATEGORY_PROCESSOR)
    SST_ELI_DOCUMENT_SUBCOMPONENT_SLOTS({"memory","Slice ports","SST::Interfaces::StandardMem"})
    UpdateProbe(SST::ComponentId_t id,SST::Params&) : SST::Component(id) {
        std::unique_ptr<SST::SubComponentSlotInfo> slots(getSubComponentSlotInfo("memory",true));
        for (int i=0;i<2;++i)
            ports[i]=slots->create<Mem>(i,SST::ComponentInfo::SHARE_NONE,
                getTimeConverter("1ps"),new Mem::Handler<UpdateProbe,&UpdateProbe::reply>(this));
        ledger=&dynamic_cast<DataStream::Port&>(*ports[0]).streams();
        check(ledger==&dynamic_cast<DataStream::Port&>(*ports[1]).streams());
        registerClock("1GHz",new SST::Clock::Handler<UpdateProbe,&UpdateProbe::progress>(this));
        registerAsPrimaryComponent();
        primaryComponentDoNotEndSim();
    }
    void init(unsigned phase) override { for (auto* p:ports) p->init(phase); }
    void setup() override {
        for (auto* p:ports) p->setup();
        store(one,A+3,2,7);
        store(one,B+3,2,8);
        ledger->beginUpdate("partition 9 quota=1\nstream 1 priority=200 read=never write=never");
        check(!ledger->pollUpdate());
        load(one,A+3,Bytes(2,7));
        load(one,B+3,Bytes(2,8));
    }
    void finish() override { for (auto* p:ports) p->finish(); }
};
