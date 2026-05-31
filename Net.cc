#ifndef NET
#define NET

#include <string.h>
#include <omnetpp.h>
#include <packet_m.h>

using namespace omnetpp;

class Net: public cSimpleModule {
private:
    cOutVector hopCountVector;
    cStdDev hopCountStats;
public:
    Net();
    virtual ~Net();
protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);
};

Define_Module(Net);

#endif /* NET */

Net::Net() {
}

Net::~Net() {
}

void Net::initialize() {
    hopCountVector.setName("Cantidad de saltos");
    hopCountStats.setName("Saltos totales");
}

void Net::finish() {
    recordScalar("Promedio de saltos", hopCountStats.getMean());
}

void Net::handleMessage(cMessage *msg) {
    Packet *pkt = (Packet *) msg;

    // Si es el destino, registrar saltos y enviar a App
    if (pkt->getDestination() == this->getParentModule()->getIndex()) {
        hopCountVector.record(pkt->getHopCount());
        hopCountStats.collect(pkt->getHopCount());
        send(msg, "toApp$o");
    }
    else {
        // Incrementar saltos y reenviar por interfaz 0
        pkt->setHopCount(pkt->getHopCount() + 1);
        send(msg, "toLnk$o", 0);
    }
}
