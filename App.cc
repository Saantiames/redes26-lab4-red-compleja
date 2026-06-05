#ifndef APP
#define APP

#include <string.h>
#include <omnetpp.h>
#include <packet_m.h>

using namespace omnetpp;

class App: public cSimpleModule {
private:
    cMessage *sendMsgEvent;
    cStdDev delayStats;
    cOutVector delayVector;
public:
    App();
    virtual ~App();
protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage *msg);
};

Define_Module(App);

#endif /* APP */

App::App() {}
App::~App() {}

void App::initialize() {
    if (par("interArrivalTime").doubleValue() != 0) {
        sendMsgEvent = new cMessage("sendEvent");
        scheduleAt(par("interArrivalTime"), sendMsgEvent);
    }
    delayStats.setName("TotalDelay");
    delayVector.setName("Delay");
}

void App::finish() {
    recordScalar("Average delay", delayStats.getMean());
    recordScalar("Number of packets", delayStats.getCount());
}

void App::handleMessage(cMessage *msg) {

    if (msg == sendMsgEvent) {
        // Crear paquete con origen marcado
        int myIndex = getParentModule()->getIndex();
        Packet *pkt = new Packet("packet", 0);
        pkt->setByteLength(par("packetByteSize"));
        pkt->setSource(myIndex);
        pkt->setDestination(par("destination"));
        pkt->setHopCount(0);

        send(pkt, "toNet$o");

        scheduleAt(simTime() + par("interArrivalTime"), sendMsgEvent);

    } else {
        simtime_t delay = simTime() - msg->getCreationTime();
        delayStats.collect(delay);
        delayVector.record(delay);
        delete(msg);
    }
}
