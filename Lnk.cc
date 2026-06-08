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
    cMessage *endServiceEvent;
    cOutVector bufferSizeVector;
    cOutVector linkUtilVector;
    simtime_t busyTime;
    simtime_t lastServiceStart;
    bool      lastWasActualSend;   // true iff endServiceEvent follows a real send()
    int bufferMaxSize;
    int droppedPackets;
    cOutVector droppedPacketsVector;

    // Slowdown recibido desde Net
    int       routeCongestionLevel;  // 0/1/2
    simtime_t emitterIAT;

    // Returns the first transmission channel along the toOut$o gate path.
    // IMPORTANT: gate("toOut$o")->getChannel() only sees the channel on the
    // *local* gate segment (lnk→Node boundary), which has no datarate.
    // The actual 1 Mbps channel lives at the network level and is found by
    // walking the full gate path with getTransmissionChannel().
    cChannel* txChannel() const {
        return gate("toOut$o")->getTransmissionChannel();
    }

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

// ─────────────────────────────────────────────────────────────────────────────

Lnk::Lnk() {
    endServiceEvent  = nullptr;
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
}

void Lnk::finish() {
    double utilization = busyTime.dbl() / simTime().dbl();
    recordScalar("Link Utilization", utilization);
    recordScalar("Dropped Packets", droppedPackets);
}

simtime_t Lnk::extraDelay(simtime_t baseDuration) const {
    if (routeCongestionLevel == 0 || emitterIAT == 0) return SimTime(0);

    cModule* appMod = getParentModule()->getSubmodule("app");
    if (!appMod || appMod->par("interArrivalTime").doubleValue() == 0)
        return SimTime(0);

    // Si mi buffer local está bajo presión, no freno — dejo pasar sin delay
    float localOcc = (bufferMaxSize > 0)
                     ? (float)buffer.getLength() / (float)bufferMaxSize
                     : 0.0f;
    if (localOcc >= 0.80f) return SimTime(0);

    double routeMult = (routeCongestionLevel == 1) ? 2.0 : 5.0;
    simtime_t d = emitterIAT * routeMult;
    return (d < baseDuration) ? baseDuration : d;
}
// ─────────────────────────────────────────────────────────────────────────────
// startNextService
//
// Serializer invariant: endServiceEvent scheduled ↔ service in progress.
// This function may only be called when endServiceEvent is NOT scheduled.
//
// Two outcomes:
//   A) Channel free  → pop message, send(), record lastServiceStart,
//                       schedule endServiceEvent at chFree + extraDelay.
//   B) Channel busy  → leave messages in queue, schedule endServiceEvent
//                       at chFree + 1 ps (retry as soon as channel clears).
//                       lastWasActualSend = false so busyTime isn't polluted.
//
// The critical fix vs. previous versions:
//   Use txChannel() = gate("toOut$o")->getTransmissionChannel() instead of
//   gate("toOut$o")->getChannel().  The datarate channel lives at the network
//   level (between Node compound-module boundaries), not on the internal
//   lnk→Node gate segment.  getChannel() on that segment returns nullptr,
//   making all channel-busy checks silently fail and causing double-sends.
// ─────────────────────────────────────────────────────────────────────────────
void Lnk::startNextService() {
    if (endServiceEvent->isScheduled()) return;  // serializer busy — shouldn't happen

    if (!par("connected").boolValue()) return;

    // Choose queue: control traffic has strict priority over data
    cQueue* src = nullptr;
    if      (!controlBuffer.isEmpty()) src = &controlBuffer;
    else if (!buffer.isEmpty())        src = &buffer;
    else return;  // nothing to send

    if (!gate("toOut$o")->isConnected()) {
        delete src->pop();  // discard if gate disconnected
        return;
    }

    // ── Check whether the transmission channel is currently busy ─────────────
    cChannel* ch = txChannel();   // walks the full gate path — finds the 1 Mbps channel
    if (ch) {
        simtime_t chFree = ch->getTransmissionFinishTime();
        if (chFree > simTime()) {
            // Channel busy: wait until it's free, then retry.
            // We do NOT pop the message; it stays in the queue.
            lastWasActualSend = false;
            scheduleAt(chFree + SimTime(1, SIMTIME_PS), endServiceEvent);
            return;
        }
    }

    // ── Channel is free: pop and send ────────────────────────────────────────
    cMessage* next = (cMessage*) src->pop();

    if (src == &buffer) {
        par("bufferLength") = buffer.getLength();
        bufferSizeVector.record(buffer.getLength());
    }

    // Compute transmission duration using the real channel's datarate
    simtime_t txDuration = SimTime(0);
    if (ch) {
        double datarate = ch->par("datarate").doubleValue();
        if (datarate > 0) {
            long bits = 0;
            cPacket* cpkt = dynamic_cast<cPacket*>(next);
            if (cpkt) bits = cpkt->getBitLength();
            if (bits == 0) bits = 8;  // minimum 1 byte
            txDuration = SimTime((double)bits / datarate);
        }
    }

    // Pacing delay: only for data packets (kind=0) on sender nodes
    simtime_t extraD = (next->getKind() == 0) ? extraDelay(txDuration) : SimTime(0);

    // ── Commit the send ───────────────────────────────────────────────────────
    send(next, "toOut$o");
    lastServiceStart  = simTime();
    lastWasActualSend = true;

    // Schedule serializer release at: channel-free-time + pacing gap.
    // ch->getTransmissionFinishTime() now reflects the just-sent packet.
    simtime_t releaseAt;
    if (ch)
        releaseAt = ch->getTransmissionFinishTime() + extraD;
    else
        releaseAt = simTime() + txDuration + extraD;

    if (releaseAt <= simTime())
        releaseAt = simTime() + SimTime(1, SIMTIME_NS);

    scheduleAt(releaseAt, endServiceEvent);
}

// ─────────────────────────────────────────────────────────────────────────────
void Lnk::handleMessage(cMessage *msg) {

    // ── Serializer token fired ───────────────────────────────────────────────
    if (msg == endServiceEvent) {
        if (lastWasActualSend) {
            // Accumulate link-busy time only when we actually transmitted
            busyTime += simTime() - lastServiceStart;
            linkUtilVector.record(busyTime.dbl() / simTime().dbl());
        }
        startNextService();
        return;
    }

    // ── Packet arriving FROM the physical link (toOut$i → toNet$o) ──────────
    // This is the receive path: the peer sent us a packet; forward it to Net.
    // The toNet gate is an internal zero-datarate connection — no serialization needed.
    if (msg->arrivedOn("toOut$i")) {
        send(msg, "toNet$o");
        return;
    }

    // ── Packets arriving FROM the Net layer (to be queued and transmitted) ───
    if (msg->arrivedOn("toNet$i")) {

        // kind=2: slowdown/pacing command from Net — no transmission, just update state
        if (msg->getKind() == 2) {
            routeCongestionLevel = (int)msg->par("congestionLevel").longValue();
            emitterIAT           = msg->par("emitterIAT").doubleValue();
            delete msg;
            return;
        }

        // kind=1,3,4,5,6,7: control traffic — high-priority queue
        if (msg->getKind() == 1 || msg->getKind() == 3 || msg->getKind() == 4 ||
            msg->getKind() == 5 || msg->getKind() == 6 || msg->getKind() == 7) {
            controlBuffer.insert(msg);
            if (!endServiceEvent->isScheduled())
                startNextService();
            return;
        }

        // kind=0: data packet — normal (lower-priority) queue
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

        delete msg;  // unknown kind — discard
    }
}
