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

using namespace omnetpp;

enum CongestionLevel {
    NONE   = 0, // ocupación < 80%
    MEDIUM = 1, // 80% <= ocupación < 95%
    LIMIT  = 2  // ocupación >= 95%
};

struct RouteInfo {
    std::vector<int> gates;
    CongestionLevel  congestion;
    int              limitCount;
};

// Kinds de mensajes
// kind 0 → paquete de datos (Packet*)
// kind 1 → feedback de congestión
// kind 2 → slowdown al Lnk local (nunca viaja por red)
// kind 3 → flood de descubrimiento
// kind 4 → confirmación de ruta

// ── Encoding de gatesPath y visitedNodes ──────────────────────────────────────
// Ambos viajan como strings de números separados por comas: "0,2,1,3,"
// Cada token es el número decimal del gate o nodo.
// El cursor de lectura (hopCursor / visitedCursor) apunta al inicio del
// próximo token dentro del string.  Avanzar = buscar la próxima ',' desde ahí.

// ── Helpers de string-path ────────────────────────────────────────────────────

// Añade un número al path (formato "n,")
static inline std::string pathAppend(const std::string& s, int value) {
    return s + std::to_string(value) + ",";
}

// Lee el token que empieza en 'cursor'; avanza cursor al siguiente token.
// Devuelve -1 si no hay más tokens.
static inline int pathRead(const std::string& s, size_t& cursor) {
    if (cursor >= s.size()) return -1;
    size_t comma = s.find(',', cursor);
    if (comma == std::string::npos) return -1;
    int val = std::stoi(s.substr(cursor, comma - cursor));
    cursor = comma + 1;
    return val;
}

// Devuelve el cursor que apunta al último token (el que fue añadido al final).
// Útil para leer el gate/nodo más reciente sin consumir el string.
static inline size_t pathLastCursor(const std::string& s) {
    if (s.empty()) return 0;
    // El string termina en ','; buscamos la penúltima coma.
    size_t end = s.size() - 1;          // posición de la ',' final
    if (end == 0) return 0;             // solo un token: "n,"
    size_t prev = s.rfind(',', end - 1);
    return (prev == std::string::npos) ? 0 : prev + 1;
}

// Comprueba si 'value' está presente en el path/visited string.
static inline bool pathContains(const std::string& s, int value) {
    size_t cur = 0;
    int v;
    while ((v = pathRead(s, cur)) != -1)
        if (v == value) return true;
    return false;
}

// Devuelve el cursor al token de índice 'idx' (0-based).
// Devuelve string::npos si el índice está fuera de rango.
static inline size_t pathCursorAt(const std::string& s, int idx) {
    size_t cur = 0;
    for (int i = 0; i < idx; i++) {
        size_t comma = s.find(',', cur);
        if (comma == std::string::npos) return std::string::npos;
        cur = comma + 1;
    }
    return cur;
}

// Cuenta los tokens en el string.
static inline int pathLen(const std::string& s) {
    int count = 0;
    size_t cur = 0;
    while (pathRead(s, cur) != -1) count++;
    return count;
}


class Net : public cSimpleModule {
private:
    cOutVector hopCountVector;
    cStdDev    hopCountStats;

    int    myIndex;
    double myIAT;

    std::map<int, std::vector<RouteInfo>> routeCache;
    std::queue<Packet*> pendingPackets;
    bool routeReady;

    std::map<int, int> routeToEmitter;
    std::map<int, int> routeToEmitterLen;

    std::map<int, std::set<int>> knownEmittersOnGate;
    std::map<int, int> lastReportedLevel;

    void startFlood(int dest);
    void handleFlood(cMessage* msg);
    void handleConfirm(cMessage* msg);
    void handleFeedback(cMessage* fb);
    void handleDataPacket(Packet* pkt);

    int  chooseBestRouteIndex(const std::vector<RouteInfo>& routes) const;
    void stampPath(Packet* pkt, const RouteInfo& route, int routeIdx);
    int  congestionLevelOf(int gate, int& limitCount) const;
    void notifyLnkSlowdown(int gateIdx, int level);
    void sendFeedback(int emitter, int reportingNode,
                      int routeIdx, int level, int limitCount);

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
    while (!pendingPackets.empty()) {
        delete pendingPackets.front();
        pendingPackets.pop();
    }
}

void Net::initialize() {
    hopCountVector.setName("Cantidad de saltos");
    hopCountStats.setName("Saltos totales");

    myIndex    = getParentModule()->getIndex();
    myIAT      = 0.0;
    routeReady = false;

    cModule* appMod = getParentModule()->getSubmodule("app");
    if (appMod->par("interArrivalTime").doubleValue() == 0) return;

    myIAT = appMod->par("interArrivalTime").doubleValue();
    int dest = appMod->par("destination").intValue();
    startFlood(dest);
}

void Net::finish() {
    recordScalar("Promedio de saltos", hopCountStats.getMean());
}

// gatesPath    = "g0,g1,..." — un token por salto recorrido.
// visitedNodes = "n0,n1,..." — un token por nodo ya visitado.
// La copia que sale por gate g arranca con gatesPath = "g," y
// visitedNodes = "<myIndex>,".
void Net::startFlood(int dest) {
    int numGates = gateSize("toLnk$o");
    if (numGates == 0) return;

    std::string visited = pathAppend("", myIndex);   // "<myIndex>,"

    for (int g = 0; g < numGates; g++) {
        if (!gate("toLnk$o", g)->isConnected()) continue;

        cMessage* flood = new cMessage("flood");
        flood->setKind(3);
        flood->addPar("source")       = myIndex;
        flood->addPar("destination")  = dest;
        flood->addPar("gatesPath")    = pathAppend("", g).c_str();  // "g,"
        flood->addPar("visitedNodes") = visited.c_str();
        send(flood, "toLnk$o", g);
    }

    std::cerr << "Node " << myIndex << ": started flood to dest=" << dest
              << " (" << numGates << " copies)\n";
}

// gatesPath[i]    = gate de salida del i-ésimo nodo hacia el destino.
// El último token de gatesPath es el gate que usó el nodo anterior;
// por simetría de enlaces es también el gate de vuelta desde este nodo.
void Net::handleFlood(cMessage* msg) {
    int source = (int)msg->par("source").longValue();
    int dest   = (int)msg->par("destination").longValue();

    std::string gates   = msg->par("gatesPath").stringValue();
    std::string visited = msg->par("visitedNodes").stringValue();

    // Detectar loop
    if (pathContains(visited, myIndex)) { delete msg; return; }

    visited = pathAppend(visited, myIndex);

    // Soy el destino: enviar confirmación
    if (dest == myIndex) {
        int len = pathLen(gates);

        // Gate de vuelta al nodo anterior = último token de gatesPath.
        int backGate = msg->getArrivalGate()->getIndex();

        // hopCursor: cursor al penúltimo token (el que debe leer el nodo anterior).
        size_t hopCursor = (len >= 2) ? pathCursorAt(gates, len - 2) : 0;

        cMessage* confirm = new cMessage("routeConfirm");
        confirm->setKind(4);
        confirm->addPar("source")      = source;
        confirm->addPar("destination") = dest;
        confirm->addPar("gatesPath")   = gates.c_str();
        confirm->addPar("hopCursor")   = (long)hopCursor;

        send(confirm, "toLnk$o", backGate);

        std::cerr << "Node " << myIndex << " (dest): confirm → gate " << backGate
                  << " hopCursor=" << hopCursor << "\n";
        delete msg;
        return;
    }

    // Nodo intermedio: reenviar por todos los gates excepto el de entrada
    int inGate   = msg->getArrivalGate()->getIndex();
    int numGates = gateSize("toLnk$o");

    for (int g = 0; g < numGates; g++) {
        if (g == inGate || !gate("toLnk$o", g)->isConnected()) continue;

        cMessage* fwd = msg->dup();
        fwd->par("gatesPath")    = pathAppend(gates, g).c_str();
        fwd->par("visitedNodes") = visited.c_str();
        send(fwd, "toLnk$o", g);
    }

    delete msg;
}

void Net::handleConfirm(cMessage* msg) {
    int    source    = (int) msg->par("source").longValue();
    int    dest      = (int) msg->par("destination").longValue();
    size_t hopCursor = (size_t)msg->par("hopCursor").longValue();

    std::string gates = msg->par("gatesPath").stringValue();

    // Soy el emisor
    if (myIndex == source) {
        RouteInfo r;
        r.congestion = NONE;
        r.limitCount = 0;

        size_t cur = 0;
        int g;
        while ((g = pathRead(gates, cur)) != -1)
            r.gates.push_back(g);

        routeCache[dest].push_back(r);

        std::cerr << "Node " << myIndex << ": new route to " << dest
                  << " (" << r.gates.size() << " hops), total="
                  << routeCache[dest].size() << "\n";

        if (!routeReady) {
            routeReady = true;
            while (!pendingPackets.empty()) {
                Packet* pkt = pendingPackets.front();
                pendingPackets.pop();
                handleDataPacket(pkt);
            }
        }

        delete msg;
        return;
    }

    // Soy un nodo intermedio
    // Leer el gate de reenvío hacia el emisor desde hopCursor.
    size_t readCur = hopCursor;
    int gateToEmitter = pathRead(gates, readCur);

    if (gateToEmitter == -1) {
        std::cerr << "Node " << myIndex << ": confirm hopCursor out of range, dropping\n";
        delete msg;
        return;
    }

    // routeLen = número de tokens hasta hopCursor inclusive (1-based)
    int routeLen = pathLen(gates.substr(0, readCur));  // tokens antes del nuevo cursor

    if (routeToEmitter.find(source) == routeToEmitter.end() ||
        routeLen < routeToEmitterLen[source]) {
        routeToEmitter[source]    = gateToEmitter;
        routeToEmitterLen[source] = routeLen;
        std::cerr << "Node " << myIndex << ": learned route to emitter "
                  << source << " via gate " << gateToEmitter
                  << " (len=" << routeLen << ")\n";
    }

    // El próximo nodo necesita el cursor al token anterior al actual.
    // hopCursor apuntaba a nuestro token; el nodo previo necesita hopCursor - 1 token.
    // Como hopCursor es un offset de bytes, calculamos el cursor al token previo.
    size_t prevCursor = 0;
    if (hopCursor > 0) {
        // Buscar la coma que precede a hopCursor dentro del string
        size_t prev = gates.rfind(',', hopCursor - 1);
        prevCursor  = (prev == std::string::npos) ? 0 : prev + 1;
    }

    cMessage* fwd = msg->dup();
    fwd->par("hopCursor") = (long)prevCursor;
    send(fwd, "toLnk$o", gateToEmitter);

    delete msg;
}

int Net::congestionLevelOf(int gate, int& limitCount) const {
    limitCount = 0;
    cModule* lnkMod = getParentModule()->getSubmodule("lnk", gate);
    if (!lnkMod) return NONE;

    int   bufLen  = lnkMod->par("bufferLength").intValue();
    int   bufSize = lnkMod->par("bufferSize").intValue();
    float occ     = (bufSize > 0) ? (float)bufLen / (float)bufSize : 0.0f;

    if (occ >= 0.95f) { limitCount = 1; return LIMIT;  }
    if (occ >= 0.80f) {               return MEDIUM; }
    return NONE;
}

int Net::chooseBestRouteIndex(const std::vector<RouteInfo>& routes) const {
    int best = 0;
    for (int i = 1; i < (int)routes.size(); i++) {
        const RouteInfo& b = routes[best];
        const RouteInfo& r = routes[i];

        if (r.congestion < b.congestion) { best = i; continue; }
        if (r.congestion > b.congestion) continue;
        if (r.congestion == LIMIT) {
            if      (r.limitCount < b.limitCount) { best = i; continue; }
            else if (r.limitCount > b.limitCount) continue;
        }
        if (r.gates.size() < b.gates.size()) best = i;
    }
    return best;
}


void Net::stampPath(Packet* pkt, const RouteInfo& route, int routeIdx) {
    int n = (int)route.gates.size();
    pkt->setPathArraySize(n);
    for (int i = 0; i < n; i++) pkt->setPath(i, route.gates[i]);
    pkt->setPathIndex(0);
    pkt->setRouteIndex(routeIdx);
}

void Net::notifyLnkSlowdown(int gateIdx, int level) {
    if (myIAT == 0) return;

    cMessage* slow = new cMessage("slowdown");
    slow->setKind(2);
    slow->addPar("congestionLevel") = level;
    slow->addPar("emitterIAT")      = myIAT;
    send(slow, "toLnk$o", gateIdx);

    std::cerr << "Node " << myIndex << ": slowdown → Lnk[" << gateIdx
              << "] level=" << level << "\n";
}

void Net::sendFeedback(int emitter, int reportingNode,
                       int routeIdx, int level, int limitCount) {
    if (routeToEmitter.find(emitter) == routeToEmitter.end()) {
        std::cerr << "Node " << myIndex << ": no route to emitter "
                  << emitter << ", dropping feedback\n";
        return;
    }

    cMessage* fb = new cMessage("feedback");
    fb->setKind(1);
    fb->addPar("origin")        = emitter;
    fb->addPar("reportingNode") = reportingNode;
    fb->addPar("routeIdx")      = routeIdx;
    fb->addPar("level")         = level;
    fb->addPar("limitCount")    = limitCount;

    int gate = routeToEmitter[emitter];
    send(fb, "toLnk$o", gate);

    std::cerr << "Node " << myIndex << ": feedback → emitter " << emitter
              << " via gate " << gate << " level=" << level << "\n";
}

void Net::handleFeedback(cMessage* fb) {
    int targetEmitter = (int)fb->par("origin").longValue();
    int routeIdx      = (int)fb->par("routeIdx").longValue();
    int level         = (int)fb->par("level").longValue();
    int limitCnt      = (int)fb->par("limitCount").longValue();

    // Soy el emisor
    if (targetEmitter == myIndex) {
        cModule* appMod = getParentModule()->getSubmodule("app");
        int dest = appMod->par("destination").intValue();

        if (routeCache.count(dest)) {
            auto& routes = routeCache[dest];
            if (routeIdx >= 0 && routeIdx < (int)routes.size()) {
                auto& r = routes[routeIdx];
                r.congestion = (CongestionLevel)level;
                if (level == LIMIT)
                    r.limitCount = std::max(r.limitCount, limitCnt);
            }

            int bestIdx = chooseBestRouteIndex(routes);
            if (!routes[bestIdx].gates.empty())
                notifyLnkSlowdown(routes[bestIdx].gates[0],
                                  (int)routes[bestIdx].congestion);

            std::cerr << "Node " << myIndex << ": updated route " << routeIdx
                      << " level=" << level << "\n";
        }

        delete fb;
        return;
    }

    // No soy el emisor: reenviar
    if (routeToEmitter.count(targetEmitter)) {
        send(fb, "toLnk$o", routeToEmitter[targetEmitter]);
    } else {
        std::cerr << "Node " << myIndex << ": no route to emitter "
                  << targetEmitter << ", dropping feedback\n";
        delete fb;
    }
}

void Net::handleDataPacket(Packet* pkt) {
    if (pkt->getDestination() == myIndex) {
        hopCountVector.record(pkt->getHopCount());
        hopCountStats.collect(pkt->getHopCount());
        send(pkt, "toApp$o");
        return;
    }

    int source = pkt->getSource();

    if (source == myIndex && !routeReady) {
        pendingPackets.push(pkt);
        std::cerr << "Node " << myIndex << ": no route yet, queuing packet\n";
        return;
    }

    if (pkt->getPathArraySize() == 0) {
        int dest = pkt->getDestination();
        if (!routeCache.count(dest) || routeCache[dest].empty()) {
            std::cerr << "Node " << myIndex << ": no routes to " << dest
                      << ", dropping\n";
            delete pkt;
            return;
        }
        auto& routes = routeCache[dest];
        int   idx    = chooseBestRouteIndex(routes);
        stampPath(pkt, routes[idx], idx);
    }

    int pathIndex = pkt->getPathIndex();
    int pathSize  = (int)pkt->getPathArraySize();

    if (pathIndex >= pathSize) {
        std::cerr << "Node " << myIndex << ": pathIndex out of range, dropping\n";
        delete pkt;
        return;
    }

    int gate = pkt->getPath(pathIndex);
    pkt->setPathIndex(pathIndex + 1);
    pkt->setHopCount(pkt->getHopCount() + 1);

    int limitCount   = 0;
    int currentLevel = congestionLevelOf(gate, limitCount);
    int routeIdx     = pkt->getRouteIndex();
    int lastLevel    = lastReportedLevel.count(gate) ? lastReportedLevel[gate] : -1;

    if (source != myIndex) {
        bool isNew = !knownEmittersOnGate[gate].count(source);
        knownEmittersOnGate[gate].insert(source);

        if (isNew && currentLevel > NONE)
            sendFeedback(source, myIndex, routeIdx, currentLevel, limitCount);
    }

    if (currentLevel != lastLevel) {
        lastReportedLevel[gate] = currentLevel;
        for (int emitter : knownEmittersOnGate[gate])
            sendFeedback(emitter, myIndex, routeIdx, currentLevel, limitCount);
    }

    send(pkt, "toLnk$o", gate);
}

void Net::handleMessage(cMessage* msg) {
    switch (msg->getKind()) {
        case 1: handleFeedback(msg);             break;
        case 3: handleFlood(msg);                break;
        case 4: handleConfirm(msg);              break;
        default: handleDataPacket((Packet*)msg); break;
    }
}
