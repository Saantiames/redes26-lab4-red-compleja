#ifndef LNK
#define LNK

#include <string.h>
#include <omnetpp.h>
#include <packet_m.h>

using namespace omnetpp;

class Lnk: public cSimpleModule {
private:
    cQueue buffer;
    cMessage *endServiceEvent;
    simtime_t serviceTime;
    cOutVector bufferSizeVector;
    cOutVector linkUtilVector;
    simtime_t busyTime;
    simtime_t lastServiceStart;
    int bufferMaxSize;
    int droppedPackets;
    cOutVector droppedPacketsVector;
public:
    Lnk();
    virtual ~Lnk();
protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);
};

Define_Module(Lnk);

#endif /* LNK */

Lnk::Lnk() {
    endServiceEvent = NULL;
}

Lnk::~Lnk() {
    cancelAndDelete(endServiceEvent);
}

void Lnk::initialize() {
    endServiceEvent = new cMessage("endService");
    bufferSizeVector.setName("Buffer Size");
    linkUtilVector.setName("Link Utilization");
    droppedPacketsVector.setName("Dropped Packets");
    busyTime = 0;
    lastServiceStart = 0;
    bufferMaxSize = par("bufferSize");  // parámetro del .ned
    droppedPackets = 0;
}

void Lnk::finish() {
    double utilization = busyTime.dbl() / simTime().dbl();
    recordScalar("Link Utilization", utilization);
    recordScalar("Dropped Packets", droppedPackets);
}

void Lnk::handleMessage(cMessage *msg) {

    if (msg == endServiceEvent) {
        // Acumular tiempo ocupado
        busyTime += simTime() - lastServiceStart;
        double utilization = busyTime.dbl() / simTime().dbl();
        linkUtilVector.record(utilization);

        if (!buffer.isEmpty()) {
            Packet* pkt = (Packet*) buffer.pop();
            bufferSizeVector.record(buffer.getLength());
            send(pkt, "toOut$o");
            serviceTime = pkt->getDuration();
            lastServiceStart = simTime();
            scheduleAt(simTime() + serviceTime, endServiceEvent);
        }
    } else {
        // En handleMessage, donde insertás al buffer:
        if (msg->arrivedOn("toNet$i")) {
            if (buffer.getLength() >= bufferMaxSize) {
                // buffer lleno → descartar
                droppedPackets++;
                droppedPacketsVector.record(droppedPackets);
                delete msg;
            } else {
                buffer.insert(msg);
                bufferSizeVector.record(buffer.getLength());
                if (!endServiceEvent->isScheduled()) {
                    lastServiceStart = simTime();
                    scheduleAt(simTime() + 0, endServiceEvent);
                }
            }
        } else {
            send(msg, "toNet$o");
        }
    }
}
