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

using namespace omnetpp;

enum CongestionLevel { NONE = 0, MEDIUM = 1, LIMIT = 2 };

class Net : public cSimpleModule {
private:
    cOutVector hopCountVector;
    cStdDev    hopCountStats;

    int    myIndex;
    double myIAT;

    // Descubrimiento de vecinos (hello/echo)
    std::set<int>         activeGates;      // gates con vecino confirmado
    std::map<int,int>     gateToNeighbor;   // gate -> índice del vecino
    std::map<int,int>     neighborToGate;   // índice del vecino -> gate local
    bool                  discoveryDone;
    int                   helloPending;
    cMessage*             dijkstraTimer;
    bool                  dijkstraPending;
    cMessage*             helloTimeout;    // cierra el descubrimiento si algún gate no responde
    int                   totalGates;      // cuántos hellos mandamos en total

    // Base de datos de estado de enlace (LSDB)
    // lsdb[u] = conjunto de vecinos de u
    std::map<int, std::set<int>> lsdb;
    bool          routingReady;
    std::set<int> lsdbReceived;  // orígenes ya procesados (evita loops)

    // Tabla de ruteo
    std::map<int,int>                   nextHopTable;  // dest -> gate local
    std::map<int, std::map<int,double>> edgeWeight;    // pesos para Dijkstra

    // Paquetes en espera hasta que las rutas estén listas
    std::queue<Packet*> pendingPackets;

    // Control de congestión
    std::map<int,int>              lastReportedLevel;    // gate -> nivel reportado
    std::map<int, std::set<int>>   knownEmittersOnGate;  // gate -> emisores conocidos

    // Cola de salida para mensajes de link-state pendientes por gate
    std::map<int, std::queue<cPacket*>> pendingLS;
    cMessage* lsFlushTimer;

    void handleHello(cMessage* msg);
    void handleEcho(cMessage* msg);

    void startLinkStateFlood();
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

    myIndex       = getParentModule()->getIndex();
    myIAT         = 0.0;
    discoveryDone = false;
    helloPending  = 0;
    routingReady  = false;
    dijkstraPending = false;
    totalGates    = 0;

    lsFlushTimer  = new cMessage("lsFlushTimer");
    dijkstraTimer = new cMessage("dijkstraTimer");
    helloTimeout  = new cMessage("helloTimeout");

    int numGates = gateSize("toLnk$o");
    for (int g = 0; g < numGates; g++) {
        // Solo mandar hello a gates con cable físico confirmado.
        // El .ini setea connected=true en los Lnk cuyo toNod[i] está cableado;
        // los demás quedan en false (default del .ned) y se saltan sin intentar
        // un send() que causaría crash en el gate exterior desconectado.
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
        // Nodo sin gates: no hay vecinos posibles
        discoveryDone = true;
        startLinkStateFlood();
    } else {
        // Timeout generoso: si algún gate no tiene vecino nunca llegará el echo.
        // 1 segundo es más que suficiente para que todos los echos válidos lleguen.
        scheduleAt(simTime() + 1.0, helloTimeout);
    }
}

void Net::finish() {
    recordScalar("Promedio de saltos", hopCountStats.getMean());
}

void Net::handleHello(cMessage* msg) {
    // Lnk estampa "inGate" en todo paquete que llega por toOut$i.
    // Lo usamos para saber nuestro gate local sin llamar a getArrivalGate().
    int inGate       = (int)msg->par("inGate").longValue();
    int senderGate   = (int)msg->par("fromGate").longValue(); // gate del EMISOR del hello
    int fromNode     = (int)msg->par("fromNode").longValue();

    gateToNeighbor[inGate]   = fromNode;
    neighborToGate[fromNode] = inGate;

    cPacket* echo = new cPacket("echo");
    echo->setKind(6);
    echo->setByteLength(16);
    // Devolvemos el gate del EMISOR (no el nuestro) para que él sepa
    // cuál de sus propios gates apunta hacia nosotros.
    echo->addPar("fromGate") = senderGate;
    echo->addPar("fromNode") = myIndex;
    send(echo, "toLnk$o", inGate);
    delete msg;
}

void Net::handleEcho(cMessage* msg) {
    // El echo devuelve fromGate = nuestro gate local original (lo pusimos nosotros
    // en el hello con addPar("fromGate") = g). No necesitamos getArrivalGate().
    int g        = (int)msg->par("fromGate").longValue();
    int neighbor = (int)msg->par("fromNode").longValue();

    activeGates.insert(g);
    gateToNeighbor[g]        = neighbor;
    neighborToGate[neighbor] = g;

    // Notificar al Lnk que este gate tiene vecino confirmado.
    // Lnk arranca con connected=false; lo activamos aquí para que
    // empiece a transmitir sin necesitar inspeccionar sus propios gates.
    cModule* lnkMod = getParentModule()->getSubmodule("lnk", g);
    if (lnkMod) lnkMod->par("connected") = true;

    helloPending--;
    std::cerr << "[DBG-ECHO] Nodo " << myIndex << ": echo del nodo " << neighbor
              << " en gate " << g << ", helloPending=" << helloPending << "\n";
    delete msg;

    if (helloPending == 0) {
        // Todos los gates respondieron: cancelar timeout y cerrar descubrimiento
        cancelEvent(helloTimeout);
        discoveryDone = true;
        std::cerr << "[DBG-ECHO] Nodo " << myIndex << ": descubrimiento COMPLETO. activeGates={";
        for (int ag : activeGates) std::cerr << ag << " ";
        std::cerr << "} neighborToGate={";
        for (auto& kv : neighborToGate) std::cerr << kv.first << "->" << kv.second << " ";
        std::cerr << "}\n";

        cModule* appMod = getParentModule()->getSubmodule("app");
        if (appMod->par("interArrivalTime").doubleValue() > 0)
            myIAT = appMod->par("interArrivalTime").doubleValue();

        startLinkStateFlood();
    }
}

// Cada nodo difunde un mensaje con su lista de vecinos (kind=7).
// Se usa flooding con control de duplicados para evitar loops.
void Net::startLinkStateFlood() {
    std::string neighborList = "";
    for (auto& kv : neighborToGate)
        neighborList += std::to_string(kv.first) + ",";

    std::cerr << "[DBG-LS] Nodo " << myIndex << ": startLinkStateFlood neighborList=" << neighborList
              << " activeGates.size=" << activeGates.size() << "\n";

    for (auto& kv : neighborToGate)
        lsdb[myIndex].insert(kv.first);
    lsdbReceived.insert(myIndex);

    for (int g : activeGates) {
        cPacket* ls = new cPacket("linkState");
        ls->setKind(7);
        ls->setByteLength(64);
        ls->addPar("origin")    = myIndex;
        ls->addPar("neighbors") = neighborList.c_str();
        pendingLS[g].push(ls);
    }

    if (!activeGates.empty() && !lsFlushTimer->isScheduled())
        scheduleAt(simTime(), lsFlushTimer);

    if (activeGates.empty()) routingReady = true;
}

void Net::handleLinkState(cMessage* msg) {
    int origin = (int)msg->par("origin").longValue();

    if (origin == myIndex || lsdbReceived.count(origin)) {
        delete msg;
        return;
    }
    lsdbReceived.insert(origin);
    std::cerr << "[DBG-LS] Nodo " << myIndex << ": LS recibido de origin=" << origin
              << " lsdbReceived.size=" << lsdbReceived.size() << "\n";

    // Parsear la lista de vecinos e insertarla en la LSDB
    std::string neighbors = msg->par("neighbors").stringValue();
    std::set<int>& nb = lsdb[origin];
    size_t pos = 0;
    while (pos < neighbors.size()) {
        size_t comma = neighbors.find(',', pos);
        if (comma == std::string::npos) break;
        nb.insert(std::stoi(neighbors.substr(pos, comma - pos)));
        pos = comma + 1;
    }

    // El paquete de link-state lleva "inGate": el gate local por donde llegó,
    // estampado por Lnk igual que hace con los hellos. Lo usamos para
    // no reenviar por donde llegó sin llamar a getArrivalGate().
    int inGate = (int)msg->par("inGate").longValue();
    for (int g : activeGates) {
        if (g == inGate) continue;
        cPacket* dup = (cPacket*)msg->dup();
        pendingLS[g].push(dup);
    }
    delete msg;

    if (!lsFlushTimer->isScheduled())
        scheduleAt(simTime() + SimTime(1, SIMTIME_NS), lsFlushTimer);

    // Debounce de Dijkstra: 50 ms garantizan que el flooding terminó
    // antes de correr el algoritmo (con ~10 saltos de diámetro y 100us/salto).
    if (dijkstraTimer->isScheduled()) cancelEvent(dijkstraTimer);
    scheduleAt(simTime() + 0.050, dijkstraTimer);
    dijkstraPending = true;
}

// Dijkstra con pesos de arista basados en congestión local.
// Para aristas que salen de este nodo se penaliza según el nivel reportado en ese gate.
// Para el resto de aristas el peso es 1.0 (sin información local).
void Net::runDijkstra() {
    std::cerr << "[DBG-DIJKSTRA] Nodo " << myIndex << ": ejecutando Dijkstra, lsdb.size="
              << lsdb.size() << " lsdbReceived.size=" << lsdbReceived.size() << "\n";

    const double INF = 1e18;
    std::map<int,double> dist;
    std::map<int,int>    prev;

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
            double w = 1.0;
            if (u == myIndex && neighborToGate.count(v)) {
                int g   = neighborToGate[v];
                int lvl = lastReportedLevel.count(g) ? lastReportedLevel[g] : 0;
                if      (lvl == LIMIT)  w = 10.0;
                else if (lvl == MEDIUM) w = 3.0;
            }
            double nd = dist[u] + w;
            if (nd < dist[v]) {
                dist[v] = nd;
                prev[v] = u;
                pq.push({nd, v});
            }
        }
    }

    // Reconstruir next-hop para cada destino alcanzable
    nextHopTable.clear();
    for (auto& [node, d] : dist) {
        if (node == myIndex || d >= INF) continue;

        // Remontar hasta el vecino directo de myIndex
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

// Ruteo salto a salto: cada nodo consulta su nextHopTable.
// Los paquetes propios que llegan antes de que las rutas estén listas
// se encolan en pendingPackets y se reenvían al terminar Dijkstra.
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
        std::cerr << "Nodo " << myIndex << ": rutas no listas, encolando paquete a "
                  << dest << "\n";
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
            if (currentLevel != lastLevel)
                lastReportedLevel[gate] = currentLevel;
            for (int emitter : knownEmittersOnGate[gate])
                sendFeedback(emitter, myIndex, gate, currentLevel, limitCount);
            if (source == myIndex)
                recomputeAndNotify();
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

    int outGate = nextHopTable[emitter];
    send(fb, "toLnk$o", outGate);
}

void Net::handleFeedback(cMessage* fb) {
    int targetEmitter = (int)fb->par("origin").longValue();
    int level         = (int)fb->par("level").longValue();

    if (targetEmitter == myIndex) {
        // Soy el emisor: actualizar pesos y recalcular rutas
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

    // No soy el emisor: reenviar hacia él
    if (nextHopTable.count(targetEmitter)) {
        send(fb, "toLnk$o", nextHopTable[targetEmitter]);
    } else {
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

// Dispatcher de mensajes
// kind=0  datos
// kind=1  feedback de congestión
// kind=5  hello (vecino nos saluda)
// kind=6  echo  (respuesta a nuestro hello)
// kind=7  flood de link-state
void Net::handleMessage(cMessage* msg) {

    if (msg == helloTimeout) {
        // Tiempo agotado: los gates que no respondieron no tienen vecino.
        // Continuamos con los vecinos confirmados hasta ahora.
        if (!discoveryDone) {
            discoveryDone = true;
            std::cerr << "[DBG-ECHO] Nodo " << myIndex << ": timeout de hello, "
                      << activeGates.size() << " de " << totalGates << " gates con vecino\n";
            cModule* appMod = getParentModule()->getSubmodule("app");
            if (appMod && appMod->par("interArrivalTime").doubleValue() > 0)
                myIAT = appMod->par("interArrivalTime").doubleValue();
            startLinkStateFlood();
        }
        return;
    }

    if (msg == dijkstraTimer) {
        dijkstraPending = false;
        runDijkstra();
        std::cerr << "[DBG-DIJKSTRA] Nodo " << myIndex << ": nextHopTable.size="
                  << nextHopTable.size() << " routingReady=" << routingReady << "\n";

        if (!routingReady && !nextHopTable.empty()) {
            routingReady = true;
            std::cerr << "[DBG-DIJKSTRA] Nodo " << myIndex << ": routingReady=TRUE, enviando "
                      << pendingPackets.size() << " paquetes encolados\n";
            flushPending();
        } else if (!routingReady && nextHopTable.empty()) {
            std::cerr << "[DBG-DIJKSTRA] Nodo " << myIndex
                      << ": ADVERTENCIA nextHopTable vacía, ruteo NO disponible\n";
        }

        // Notificar slowdown si este nodo es emisor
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
        // Enviar un mensaje por gate en cada tick del timer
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
