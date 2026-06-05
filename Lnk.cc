#ifndef LNK
#define LNK

#include <string.h>
#include <omnetpp.h>
#include <packet_m.h>

using namespace omnetpp;

class Lnk: public cSimpleModule {
public:
    cQueue buffer;

private:
    cMessage *endServiceEvent;
    cOutVector bufferSizeVector;
    cOutVector linkUtilVector;
    simtime_t busyTime;
    simtime_t lastServiceStart;
    int bufferMaxSize;
    int droppedPackets;
    cOutVector droppedPacketsVector;

    // Slowdown recibido desde Net
    int       routeCongestionLevel;  // 0/1/2
    simtime_t emitterIAT;

    simtime_t extraDelay(simtime_t baseDuration) const;
    void startNextService();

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
    buffer.setName("buffer");
    bufferSizeVector.setName("Buffer Size");
    linkUtilVector.setName("Link Utilization");
    droppedPacketsVector.setName("Dropped Packets");
    busyTime             = 0;
    lastServiceStart     = 0;
    bufferMaxSize        = par("bufferSize");
    droppedPackets       = 0;
    routeCongestionLevel = 0;
    emitterIAT           = 0;
    par("bufferLength")  = 0;
}

void Lnk::finish() {
    double utilization = busyTime.dbl() / simTime().dbl();
    recordScalar("Link Utilization", utilization);
    recordScalar("Dropped Packets", droppedPackets);
}

simtime_t Lnk::extraDelay(simtime_t baseDuration) const {
    if (routeCongestionLevel == 0 || emitterIAT == 0) return SimTime(0);

    // Solo aplicar slowdown si este Lnk pertenece al nodo generador
    // asi que si no es generador, cortamos
    cModule* appMod = getParentModule()->getSubmodule("app");
    if (!appMod || appMod->par("interArrivalTime").doubleValue() == 0) {
        return SimTime(0);
    }

    // Multiplicador por congestión de ruta
    double routeMult = (routeCongestionLevel == 1) ? 2.0 : 5.0;

    // Divisor por congestión local del buffer emisor
    float localOcc = (bufferMaxSize > 0)
                     ? (float)buffer.getLength() / (float)bufferMaxSize
                     : 0.0f;
    double localDiv = 1.0;
    if      (localOcc >= 0.95f) localDiv = 5.0;
    else if (localOcc >= 0.80f) localDiv =  2.0;

    simtime_t d = emitterIAT * (routeMult / localDiv);
    std::cerr << "[LNK] extraDelay called: level=" << routeCongestionLevel
              << " iat=" << emitterIAT
              << " appIAT=" << appMod->par("interArrivalTime").doubleValue() << "\n" << std::flush;

    // Piso: nunca menos que el tiempo de transmisión de un paquete
    return (d < baseDuration) ? baseDuration : d;
}

// startNextService — saca el próximo mensaje del buffer y lo despacha
void Lnk::startNextService() {
    if (buffer.isEmpty()) return;
    if (endServiceEvent->isScheduled()) return; // ya hay un envío en curso

    cMessage* next = (cMessage*) buffer.pop();
    par("bufferLength") = buffer.getLength();
    bufferSizeVector.record(buffer.getLength());

    simtime_t baseDuration = SimTime(0);
    if (dynamic_cast<Packet*>(next)) {
        baseDuration = ((Packet*)next)->getDuration();
    }

    simtime_t totalTime = (next->getKind() == 0)
                          ? baseDuration + extraDelay(baseDuration)
                          : SimTime(0);

    // Verificar que el canal no esté ocupado
    cChannel* ch = gate("toOut$o")->getTransmissionChannel();
    if (ch && ch->isBusy()) {
        buffer.insert(next);  // reencolar al final, o usar insertBefore solo si no está vacío
        par("bufferLength") = buffer.getLength();
        scheduleAt(ch->getTransmissionFinishTime(), endServiceEvent);
        return;
    }

    send(next, "toOut$o");
    lastServiceStart = simTime();
    scheduleAt(simTime() + totalTime, endServiceEvent);
}

// ---------------------------------------------------------------------------
// handleMessage
// ---------------------------------------------------------------------------
void Lnk::handleMessage(cMessage *msg) {

    // ── Fin de servicio ──────────────────────────────────────────────────
    if (msg == endServiceEvent) {
        busyTime += simTime() - lastServiceStart;
        linkUtilVector.record(busyTime.dbl() / simTime().dbl());
        startNextService();
        return;
    }

    // ── Llegada desde el canal físico ────────────────────────────────────
    if (msg->arrivedOn("toOut$i")) {
        send(msg, "toNet$o");
        return;
    }

    // ── Llegada desde Net ────────────────────────────────────────────────
    if (msg->arrivedOn("toNet$i")) {

        // kind=2: actualización de slowdown desde Net — no entra al buffer
        if (msg->getKind() == 2) {
            routeCongestionLevel = (int) msg->par("congestionLevel").longValue();
            emitterIAT           = msg->par("emitterIAT").doubleValue();
            std::cerr << "Lnk: slowdown updated, level=" << routeCongestionLevel << "\n";
            delete msg;
            return;
        }

        // kind=1: feedback de congestión con prioridad alta
        if (msg->getKind() == 1) {
            if (buffer.isEmpty()) {
                buffer.insert(msg);
            } else {
                buffer.insertBefore(buffer.front(), msg);
            }

            // Si el buffer superó el límite, dropear el último (menor prioridad)
            if (buffer.getLength() > bufferMaxSize) {
                cMessage* dropped = (cMessage*) buffer.back();
                buffer.remove(dropped);
                if (dynamic_cast<Packet*>(dropped)) {
                    droppedPackets++;
                    droppedPacketsVector.record(droppedPackets);
                }
                delete dropped;
            }

            par("bufferLength") = buffer.getLength();
            bufferSizeVector.record(buffer.getLength());

            if (!endServiceEvent->isScheduled()) {
                startNextService();
            }
            return;
        }

        // ── Paquete de datos normal (kind=0) ─────────────────────────────
        Packet* pkt = (Packet*) msg;

        if (buffer.getLength() >= bufferMaxSize) {
            droppedPackets++;
            droppedPacketsVector.record(droppedPackets);
            delete pkt;
            return;
        }

        buffer.insert(pkt);
        par("bufferLength") = buffer.getLength();
        bufferSizeVector.record(buffer.getLength());

        if (!endServiceEvent->isScheduled()) {
            startNextService();
        }
    }
}
