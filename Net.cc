#ifndef NET
#define NET

#include <string.h>
#include <omnetpp.h>
#include <packet_m.h>
#include <map>
#include <vector>
#include <set>
#include <queue>
#include <climits>
#include <algorithm>
#include <sstream>

using namespace omnetpp;

enum CongestionLevel { NONE = 0, MEDIUM = 1, LIMIT = 2 };

// Intervalo mínimo entre re-floods del mismo nodo (evita tormentas de LS)
static const double LS_COOLDOWN = 0.200;  // 200 ms

class Net : public cSimpleModule {
private:
    cOutVector hopCountVector;
    cStdDev    hopCountStats;

    int    myIndex;
    double myIAT;

    // Descubrimiento de vecinos (hello/echo)
    std::set<int>         activeGates;
    std::map<int,int>     gateToNeighbor;
    std::map<int,int>     neighborToGate;
    bool                  discoveryDone;
    int                   helloPending;
    cMessage*             dijkstraTimer;
    bool                  dijkstraPending;
    cMessage*             helloTimeout;
    int                   totalGates;

    // LSDB extendida: vecinos + pesos de arista
    // lsdb[u]          = conjunto de vecinos de u
    // edgeWeight[u][v] = peso de la arista u->v según el último LS de u
    std::map<int, std::set<int>>         lsdb;
    std::map<int, std::map<int,double>>  edgeWeight;
    bool          routingReady;

    // Control de duplicados con número de secuencia (permite re-floods)
    std::map<int,int> lsdbSeqNum;   // origen -> último seq procesado
    int               mySeqNum;     // secuencia propia, incrementa en cada flood

    // Cooldown de re-flood propio
    cMessage* lsRefloodTimer;
    bool      lsRefloodPending;

    // Tabla de ruteo
    std::map<int,int> nextHopTable;

    // Paquetes en espera hasta que las rutas estén listas
    std::queue<Packet*> pendingPackets;

    // Control de congestión local
    std::map<int,int>              lastReportedLevel;
    std::map<int, std::set<int>>   knownEmittersOnGate;

    // Cola de salida para mensajes de link-state pendientes por gate
    std::map<int, std::queue<cPacket*>> pendingLS;
    cMessage* lsFlushTimer;

    void handleHello(cMessage* msg);
    void handleEcho(cMessage* msg);

    // Construye el string "vecino:peso,..." con los pesos actuales de mis aristas
    std::string buildWeightString();
    void floodLinkState();           // flood inmediato (descubrimiento inicial)
    void scheduleReflood();          // reflood con cooldown (cambio de congestión)
    void handleLinkState(cMessage* msg);

    void runDijkstra();
    void flushPending();

    void handleDataPacket(Packet* pkt);
    void handleFeedback(cMessage* fb);

    int  congestionLevelOf(int gate, int& limitCount) const;
    void notifyLnkSlowdown(int gateIdx, int level);
    void sendFeedback(int emitter, int reportingNode, int gate, int level, int limitCount);
    void recomputeAndNotify();

public:
    Net();
    virtual ~Net();

protected:
    virtual void initialize();
    virtual void finish();
    virtual void handleMessage(cMessage* msg);
};

Define_Module(Net);
#endif /* NET */

Net::Net() {}

Net::~Net() {
    cancelAndDelete(dijkstraTimer);
    cancelAndDelete(lsFlushTimer);
    cancelAndDelete(helloTimeout);
    cancelAndDelete(lsRefloodTimer);
    for (auto& kv : pendingLS)
        while (!kv.second.empty()) { delete kv.second.front(); kv.second.pop(); }
    while (!pendingPackets.empty()) {
        delete pendingPackets.front();
        pendingPackets.pop();
    }
}

void Net::initialize() {
    hopCountVector.setName("Cantidad de saltos");
    hopCountStats.setName("Saltos totales");

    myIndex          = getParentModule()->getIndex();
    myIAT            = 0.0;
    discoveryDone    = false;
    helloPending     = 0;
    routingReady     = false;
    dijkstraPending  = false;
    totalGates       = 0;
    mySeqNum         = 0;
    lsRefloodPending = false;

    lsFlushTimer    = new cMessage("lsFlushTimer");
    dijkstraTimer   = new cMessage("dijkstraTimer");
    helloTimeout    = new cMessage("helloTimeout");
    lsRefloodTimer  = new cMessage("lsRefloodTimer");

    int numGates = gateSize("toLnk$o");
    for (int g = 0; g < numGates; g++) {
        cModule* lnkMod = getParentModule()->getSubmodule("lnk", g);
        if (!lnkMod || !lnkMod->par("connected").boolValue()) continue;

        cPacket* hello = new cPacket("hello");
        hello->setKind(5);
        hello->setByteLength(16);
        hello->addPar("fromGate") = g;
        hello->addPar("fromNode") = myIndex;
        send(hello, "toLnk$o", g);
        helloPending++;
    }
    totalGates = helloPending;

    if (totalGates == 0) {
        discoveryDone = true;
        floodLinkState();
    } else {
        scheduleAt(simTime() + 1.0, helloTimeout);
    }
}

void Net::finish() {
    recordScalar("Promedio de saltos", hopCountStats.getMean());
}

// ── Hello / Echo ─────────────────────────────────────────────────────────────

void Net::handleHello(cMessage* msg) {
    int inGate     = (int)msg->par("inGate").longValue();
    int senderGate = (int)msg->par("fromGate").longValue();
    int fromNode   = (int)msg->par("fromNode").longValue();

    gateToNeighbor[inGate]   = fromNode;
    neighborToGate[fromNode] = inGate;

    cPacket* echo = new cPacket("echo");
    echo->setKind(6);
    echo->setByteLength(16);
    echo->addPar("fromGate") = senderGate;
    echo->addPar("fromNode") = myIndex;
    send(echo, "toLnk$o", inGate);
    delete msg;
}

void Net::handleEcho(cMessage* msg) {
    int g        = (int)msg->par("fromGate").longValue();
    int neighbor = (int)msg->par("fromNode").longValue();

    activeGates.insert(g);
    gateToNeighbor[g]        = neighbor;
    neighborToGate[neighbor] = g;

    cModule* lnkMod = getParentModule()->getSubmodule("lnk", g);
    if (lnkMod) lnkMod->par("connected") = true;

    helloPending--;
    delete msg;

    if (helloPending == 0) {
        cancelEvent(helloTimeout);
        discoveryDone = true;

        cModule* appMod = getParentModule()->getSubmodule("app");
        if (appMod->par("interArrivalTime").doubleValue() > 0)
            myIAT = appMod->par("interArrivalTime").doubleValue();

        floodLinkState();
    }
}

// ── Link-State flooding ───────────────────────────────────────────────────────

// Construye "vecino:peso,vecino:peso,..." usando los pesos actuales de mis gates.
// Los vecinos sin congestión reportada tienen peso 1.0.
std::string Net::buildWeightString() {
    std::ostringstream oss;
    for (auto& kv : neighborToGate) {
        int neighbor = kv.first;
        int g        = kv.second;
        double w     = 1.0;
        if (lastReportedLevel.count(g)) {
            int lvl = lastReportedLevel[g];
            if      (lvl == LIMIT)  w = 10.0;
            else if (lvl == MEDIUM) w = 3.0;
        }
        oss << neighbor << ":" << w << ",";
    }
    return oss.str();
}

// Flood inicial (o re-flood inmediato tras descubrimiento).
void Net::floodLinkState() {
    mySeqNum++;
    std::string weightStr = buildWeightString();

    // Actualizar mi propia entrada en la LSDB
    lsdb[myIndex].clear();
    edgeWeight[myIndex].clear();
    for (auto& kv : neighborToGate) {
        int neighbor = kv.first;
        int g        = kv.second;
        lsdb[myIndex].insert(neighbor);
        double w = 1.0;
        if (lastReportedLevel.count(g)) {
            int lvl = lastReportedLevel[g];
            if      (lvl == LIMIT)  w = 10.0;
            else if (lvl == MEDIUM) w = 3.0;
        }
        edgeWeight[myIndex][neighbor] = w;
    }
    lsdbSeqNum[myIndex] = mySeqNum;

    for (int g : activeGates) {
        cPacket* ls = new cPacket("linkState");
        ls->setKind(7);
        ls->setByteLength(64);
        ls->addPar("origin")    = myIndex;
        ls->addPar("seq")       = mySeqNum;
        ls->addPar("neighbors") = weightStr.c_str();  // "vecino:peso,..."
        pendingLS[g].push(ls);
    }

    if (!activeGates.empty() && !lsFlushTimer->isScheduled())
        scheduleAt(simTime(), lsFlushTimer);

    if (activeGates.empty()) routingReady = true;
}

// Re-flood con cooldown: si ya hay uno pendiente no lo duplica.
void Net::scheduleReflood() {
    if (lsRefloodPending) return;
    lsRefloodPending = true;
    if (!lsRefloodTimer->isScheduled())
        scheduleAt(simTime() + LS_COOLDOWN, lsRefloodTimer);
}

void Net::handleLinkState(cMessage* msg) {
    int origin = (int)msg->par("origin").longValue();
    int seq    = (int)msg->par("seq").longValue();

    // Descartar si ya procesamos una versión igual o más nueva
    if (lsdbSeqNum.count(origin) && seq <= lsdbSeqNum[origin]) {
        delete msg;
        return;
    }
    lsdbSeqNum[origin] = seq;

    // Parsear "vecino:peso,vecino:peso,..."
    std::string raw = msg->par("neighbors").stringValue();
    lsdb[origin].clear();
    edgeWeight[origin].clear();

    size_t pos = 0;
    while (pos < raw.size()) {
        size_t colon = raw.find(':', pos);
        size_t comma = raw.find(',', pos);
        if (colon == std::string::npos || colon >= comma) break;

        int    nb = std::stoi(raw.substr(pos, colon - pos));
        double w  = std::stod(raw.substr(colon + 1, comma - colon - 1));
        lsdb[origin].insert(nb);
        edgeWeight[origin][nb] = w;
        pos = comma + 1;
    }

    // Re-floodear a todos los gates excepto el de entrada
    int inGate = (int)msg->par("inGate").longValue();
    for (int g : activeGates) {
        if (g == inGate) continue;
        cPacket* dup = (cPacket*)msg->dup();
        pendingLS[g].push(dup);
    }
    delete msg;

    if (!lsFlushTimer->isScheduled())
        scheduleAt(simTime() + SimTime(1, SIMTIME_NS), lsFlushTimer);

    // Debounce Dijkstra: 50ms para que el flood se propague
    if (dijkstraTimer->isScheduled()) cancelEvent(dijkstraTimer);
    scheduleAt(simTime() + 0.050, dijkstraTimer);
    dijkstraPending = true;
}

// ── Dijkstra con pesos globales ───────────────────────────────────────────────
//
// Cada nodo usa edgeWeight para todas las aristas de la red.
// Para sus propias aristas de salida, sobreescribe con el nivel local
// (información más fresca que la del último LS enviado).

void Net::runDijkstra() {
    const double INF = 1e18;
    std::map<int,double> dist;
    std::map<int,int>    prev;

    // Recopilar todos los nodos conocidos
    for (auto& kv : lsdb) {
        dist[kv.first] = INF;
        prev[kv.first] = -1;
        for (int nb : kv.second) {
            dist[nb] = INF;
            prev[nb] = -1;
        }
    }
    dist[myIndex] = 0.0;

    std::priority_queue<
        std::pair<double,int>,
        std::vector<std::pair<double,int>>,
        std::greater<std::pair<double,int>>
    > pq;
    pq.push({0.0, myIndex});

    while (!pq.empty()) {
        auto [d, u] = pq.top(); pq.pop();
        if (d > dist[u]) continue;
        if (lsdb.find(u) == lsdb.end()) continue;

        for (int v : lsdb[u]) {
            // Peso base: lo que el nodo u publicó en su último LS
            double w = 1.0;
            if (edgeWeight.count(u) && edgeWeight[u].count(v))
                w = edgeWeight[u][v];

            // Para mis propias aristas de salida: usar nivel local (más fresco)
            if (u == myIndex && neighborToGate.count(v)) {
                int g   = neighborToGate[v];
                int lvl = lastReportedLevel.count(g) ? lastReportedLevel[g] : NONE;
                if      (lvl == LIMIT)  w = 10.0;
                else if (lvl == MEDIUM) w = 3.0;
                else                    w = 1.0;
            }

            double nd = dist[u] + w;
            if (nd < dist[v]) {
                dist[v] = nd;
                prev[v] = u;
                pq.push({nd, v});
            }
        }
    }

    // Reconstruir next-hop
    nextHopTable.clear();
    for (auto& [node, d] : dist) {
        if (node == myIndex || d >= INF) continue;
        int cur = node;
        while (prev[cur] != -1 && prev[cur] != myIndex)
            cur = prev[cur];
        if (prev[cur] == myIndex && neighborToGate.count(cur))
            nextHopTable[node] = neighborToGate[cur];
    }
}

void Net::flushPending() {
    while (!pendingPackets.empty()) {
        Packet* pkt = pendingPackets.front();
        pendingPackets.pop();
        handleDataPacket(pkt);
    }
}

// ── Datos y congestión ────────────────────────────────────────────────────────

void Net::handleDataPacket(Packet* pkt) {
    int dest   = pkt->getDestination();
    int source = pkt->getSource();

    if (dest == myIndex) {
        hopCountVector.record(pkt->getHopCount());
        hopCountStats.collect(pkt->getHopCount());
        send(pkt, "toApp$o");
        return;
    }

    if (source == myIndex && !routingReady) {
        pendingPackets.push(pkt);
        return;
    }

    if (!nextHopTable.count(dest)) {
        std::cerr << "Nodo " << myIndex << ": sin ruta a " << dest << ", descartando\n";
        delete pkt;
        return;
    }

    int gate = nextHopTable[dest];
    pkt->setHopCount(pkt->getHopCount() + 1);

    if (par("congestionControl").boolValue()) {
        bool isNew = (knownEmittersOnGate[gate].count(source) == 0);
        knownEmittersOnGate[gate].insert(source);

        int limitCount   = 0;
        int currentLevel = congestionLevelOf(gate, limitCount);
        int lastLevel    = lastReportedLevel.count(gate) ? lastReportedLevel[gate] : -1;

        if (currentLevel != lastLevel || (isNew && currentLevel > NONE)) {
            if (currentLevel != lastLevel) {
                lastReportedLevel[gate] = currentLevel;

                // ── CAMBIO CLAVE ──────────────────────────────────────────
                // El nivel cambió: re-floodear el LS con los nuevos pesos
                // para que los demás nodos actualicen sus tablas.
                scheduleReflood();
                // ─────────────────────────────────────────────────────────

                recomputeAndNotify();
            }
            for (int emitter : knownEmittersOnGate[gate])
                sendFeedback(emitter, myIndex, gate, currentLevel, limitCount);
        }
    }

    send(pkt, "toLnk$o", gate);
}

int Net::congestionLevelOf(int gate, int& limitCount) const {
    limitCount = 0;
    cModule* lnkMod = getParentModule()->getSubmodule("lnk", gate);
    if (!lnkMod) return NONE;

    int   bufLen  = lnkMod->par("bufferLength").intValue();
    int   bufSize = lnkMod->par("bufferSize").intValue();
    float occ     = (bufSize > 0) ? (float)bufLen / (float)bufSize : 0.0f;

    if (occ >= 0.95f) { limitCount = 1; return LIMIT;  }
    if (occ >= 0.80f)                   return MEDIUM;
    return NONE;
}

void Net::notifyLnkSlowdown(int gateIdx, int level) {
    if (!par("congestionControl").boolValue()) return;
    if (myIAT == 0) return;
    cPacket* slow = new cPacket("slowdown");
    slow->setKind(2);
    slow->setByteLength(16);
    slow->addPar("congestionLevel") = level;
    slow->addPar("emitterIAT")      = myIAT;
    send(slow, "toLnk$o", gateIdx);
}

void Net::sendFeedback(int emitter, int reportingNode, int gate,
                       int level, int limitCount) {
    if (emitter == myIndex) {
        recomputeAndNotify();
        return;
    }
    if (!nextHopTable.count(emitter)) {
        std::cerr << "Nodo " << myIndex << ": sin ruta al emisor "
                  << emitter << ", descartando feedback\n";
        return;
    }
    cPacket* fb = new cPacket("feedback");
    fb->setKind(1);
    fb->setByteLength(32);
    fb->addPar("origin")        = emitter;
    fb->addPar("reportingNode") = reportingNode;
    fb->addPar("reportGate")    = gate;
    fb->addPar("level")         = level;
    fb->addPar("limitCount")    = limitCount;
    send(fb, "toLnk$o", nextHopTable[emitter]);
}

void Net::handleFeedback(cMessage* fb) {
    int targetEmitter = (int)fb->par("origin").longValue();
    int level         = (int)fb->par("level").longValue();

    if (targetEmitter == myIndex) {
        cModule* appMod = getParentModule()->getSubmodule("app");
        int dest = appMod->par("destination").intValue();
        if (nextHopTable.count(dest)) {
            int outGate  = nextHopTable[dest];
            int prevLevel = lastReportedLevel.count(outGate)
                            ? lastReportedLevel[outGate] : -1;
            if (level != prevLevel) {
                lastReportedLevel[outGate] = level;
                recomputeAndNotify();
            }
        }
        delete fb;
        return;
    }

    if (nextHopTable.count(targetEmitter))
        send(fb, "toLnk$o", nextHopTable[targetEmitter]);
    else {
        std::cerr << "Nodo " << myIndex << ": sin ruta al emisor "
                  << targetEmitter << ", descartando feedback\n";
        delete fb;
    }
}

void Net::recomputeAndNotify() {
    if (dijkstraTimer->isScheduled())
        cancelEvent(dijkstraTimer);
    scheduleAt(simTime() + 0.001, dijkstraTimer);
    dijkstraPending = true;
}

// ── Dispatcher ───────────────────────────────────────────────────────────────

void Net::handleMessage(cMessage* msg) {

    if (msg == helloTimeout) {
        if (!discoveryDone) {
            discoveryDone = true;
            cModule* appMod = getParentModule()->getSubmodule("app");
            if (appMod && appMod->par("interArrivalTime").doubleValue() > 0)
                myIAT = appMod->par("interArrivalTime").doubleValue();
            floodLinkState();
        }
        return;
    }

    if (msg == lsRefloodTimer) {
        lsRefloodPending = false;
        floodLinkState();
        return;
    }

    if (msg == dijkstraTimer) {
        dijkstraPending = false;
        runDijkstra();

        if (!routingReady && !nextHopTable.empty()) {
            routingReady = true;
            flushPending();
        }

        cModule* appMod = getParentModule()->getSubmodule("app");
        if (appMod && appMod->par("interArrivalTime").doubleValue() > 0) {
            int dest = appMod->par("destination").intValue();
            if (nextHopTable.count(dest)) {
                int outGate = nextHopTable[dest];
                int level   = lastReportedLevel.count(outGate)
                              ? lastReportedLevel[outGate] : NONE;
                notifyLnkSlowdown(outGate, level);
            }
        }
        return;
    }

    if (msg == lsFlushTimer) {
        bool stillPending = false;
        for (auto& kv : pendingLS) {
            auto& q = kv.second;
            if (q.empty()) continue;
            send(q.front(), "toLnk$o", kv.first);
            q.pop();
            if (!q.empty()) stillPending = true;
        }
        if (stillPending)
            scheduleAt(simTime() + SimTime(1, SIMTIME_NS), lsFlushTimer);
        return;
    }

    switch (msg->getKind()) {
        case 0: handleDataPacket((Packet*)msg); break;
        case 1: handleFeedback(msg);            break;
        case 5: handleHello(msg);               break;
        case 6: handleEcho(msg);                break;
        case 7: handleLinkState(msg);           break;
        default:
            std::cerr << "Nodo " << myIndex << ": kind desconocido="
                      << msg->getKind() << ", descartando\n";
            delete msg;
            break;
    }
}
