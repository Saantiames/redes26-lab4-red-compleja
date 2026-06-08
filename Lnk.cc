#ifndef LNK
#define LNK

#include <string.h>
#include <omnetpp.h>
#include <packet_m.h>

using namespace omnetpp;

class Lnk: public cSimpleModule {
public:
    cQueue buffer;
    cQueue controlBuffer;

private:
    cMessage*   endServiceEvent;
    cOutVector  bufferSizeVector;
    cOutVector  linkUtilVector;
    simtime_t   busyTime;
    simtime_t   lastServiceStart;
    bool        lastWasActualSend;  // true si endServiceEvent corresponde a un send() real
    int         bufferMaxSize;
    int         droppedPackets;
    cOutVector  droppedPacketsVector;

    // Nivel de congestión y tasa de llegada recibidos desde Net
    int       routeCongestionLevel;  // 0 / 1 / 2
    simtime_t emitterIAT;

    // Datarate leído del parámetro .ned en initialize(); no se toca ningún canal.
    double    datarate;

    // Tiempo en que el canal quedará libre (lo llevamos nosotros, sin consultar gates).
    simtime_t txFinishTime;

    simtime_t txDurationOf(cMessage* msg) const;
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
    endServiceEvent   = nullptr;
    lastWasActualSend = false;
}

Lnk::~Lnk() {
    cancelAndDelete(endServiceEvent);
}

void Lnk::initialize() {
    endServiceEvent = new cMessage("endService");
    buffer.setName("buffer");
    controlBuffer.setName("controlBuffer");
    bufferSizeVector.setName("Buffer Size");
    linkUtilVector.setName("Link Utilization");
    droppedPacketsVector.setName("Dropped Packets");
    busyTime          = 0;
    lastServiceStart  = 0;
    lastWasActualSend = false;
    bufferMaxSize     = par("bufferSize");
    droppedPackets    = 0;
    routeCongestionLevel = 0;
    emitterIAT           = 0;
    par("bufferLength")  = 0;
    datarate             = par("datarate").doubleValue();
    txFinishTime         = SimTime(0);
}

void Lnk::finish() {
    double utilization = busyTime.dbl() / simTime().dbl();
    recordScalar("Link Utilization", utilization);
    recordScalar("Dropped Packets",  droppedPackets);
}

simtime_t Lnk::txDurationOf(cMessage* msg) const {
    if (datarate <= 0) return SimTime(1, SIMTIME_NS);
    long bits = 0;
    cPacket* cpkt = dynamic_cast<cPacket*>(msg);
    if (cpkt) bits = cpkt->getBitLength();
    if (bits == 0) bits = 8;  // mínimo 1 byte
    return SimTime((double)bits / datarate);
}

simtime_t Lnk::extraDelay(simtime_t baseDuration) const {
    if (routeCongestionLevel == 0 || emitterIAT == 0) return SimTime(0);

    cModule* appMod = getParentModule()->getSubmodule("app");
    if (!appMod || appMod->par("interArrivalTime").doubleValue() == 0)
        return SimTime(0);

    // Si el buffer local está bajo presión dejamos pasar sin delay adicional
    float localOcc = (bufferMaxSize > 0)
                     ? (float)buffer.getLength() / (float)bufferMaxSize
                     : 0.0f;
    if (localOcc >= 0.80f) return SimTime(0);

    double routeMult = (routeCongestionLevel == 1) ? 2.0 : 5.0;
    simtime_t d = emitterIAT * routeMult;
    return (d < baseDuration) ? baseDuration : d;
}

// startNextService
//
// Invariante del serializador: endServiceEvent programado <=> servicio en curso.
// Esta función solo debe llamarse cuando endServiceEvent NO está programado.
//
// El datarate viene de par("datarate"), no del canal. La ocupación del enlace
// la llevamos con txFinishTime: si txFinishTime > simTime() el enlace está
// ocupado y esperamos sin desencolar nada.
void Lnk::startNextService() {
    if (endServiceEvent->isScheduled()) return;

    if (!par("connected").boolValue()) return;

    // El tráfico de control tiene prioridad estricta sobre los datos
    cQueue* src = nullptr;
    if      (!controlBuffer.isEmpty()) src = &controlBuffer;
    else if (!buffer.isEmpty())        src = &buffer;
    else return;

    // Enlace ocupado: esperamos sin sacar nada de la cola
    if (txFinishTime > simTime()) {
        lastWasActualSend = false;
        scheduleAt(txFinishTime + SimTime(1, SIMTIME_PS), endServiceEvent);
        return;
    }

    // Enlace libre: extraer y enviar
    cMessage* next = (cMessage*) src->pop();

    if (src == &buffer) {
        par("bufferLength") = buffer.getLength();
        bufferSizeVector.record(buffer.getLength());
    }

    simtime_t txDur  = txDurationOf(next);
    simtime_t extraD = (next->getKind() == 0) ? extraDelay(txDur) : SimTime(0);

    send(next, "toOut$o");
    txFinishTime      = simTime() + txDur;
    lastServiceStart  = simTime();
    lastWasActualSend = true;

    simtime_t releaseAt = txFinishTime + extraD;
    if (releaseAt <= simTime())
        releaseAt = simTime() + SimTime(1, SIMTIME_NS);

    scheduleAt(releaseAt, endServiceEvent);
}

void Lnk::handleMessage(cMessage *msg) {

    // Token del serializador
    if (msg == endServiceEvent) {
        if (lastWasActualSend) {
            busyTime += simTime() - lastServiceStart;
            linkUtilVector.record(busyTime.dbl() / simTime().dbl());
        }
        startNextService();
        return;
    }

    // Paquete recibido desde el enlace físico (toOut$i -> toNet$o).
    // Estampamos nuestro índice de gate como "inGate" en hellos (kind=5) y
    // link-states (kind=7) para que Net sepa por dónde llegaron
    // sin necesidad de llamar a getArrivalGate().
    if (msg->arrivedOn("toOut$i")) {
        int kind = msg->getKind();
        if (kind == 5 || kind == 7) {
            if (!msg->hasPar("inGate"))
                msg->addPar("inGate");
            msg->par("inGate") = getIndex();
        }
        send(msg, "toNet$o");
        return;
    }

    // Paquetes llegando desde la capa Net (para encolar y transmitir)
    if (msg->arrivedOn("toNet$i")) {

        // kind=2: comando de ralentización desde Net; no se transmite
        if (msg->getKind() == 2) {
            routeCongestionLevel = (int)msg->par("congestionLevel").longValue();
            emitterIAT           = msg->par("emitterIAT").doubleValue();
            delete msg;
            return;
        }

        // kind=1,3,4,5,6,7: tráfico de control (cola de alta prioridad)
        if (msg->getKind() == 1 || msg->getKind() == 3 || msg->getKind() == 4 ||
            msg->getKind() == 5 || msg->getKind() == 6 || msg->getKind() == 7) {
            controlBuffer.insert(msg);
            if (!endServiceEvent->isScheduled())
                startNextService();
            return;
        }

        // kind=0: paquete de datos (cola normal, menor prioridad)
        if (msg->getKind() == 0) {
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
            if (!endServiceEvent->isScheduled())
                startNextService();
            return;
        }

        delete msg;  // kind desconocido
    }
}
