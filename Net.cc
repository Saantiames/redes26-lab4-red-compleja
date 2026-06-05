#ifndef NET
#define NET

#include <string.h>
#include <omnetpp.h>
#include <packet_m.h>
#include <map>
#include <vector>
#include <set>
#include <climits>

using namespace omnetpp;

enum CongestionLevel {
    NONE   = 0, // ocupacion de todos los ruters en el camino < 80%
    MEDIUM = 1, // 80% <= ocupacion de algun ruter en el camino < 95%
    LIMIT  = 2 // ocupacion de algun ruter en el camino >= 95%
};

struct RouteInfo {
    std::vector<int> gates;
    std::vector<int> nodeIds;
    CongestionLevel  congestion;
    int              limitCount;
};

class Net : public cSimpleModule {
private:
    cOutVector hopCountVector;
    cStdDev    hopCountStats;

    int myIndex;
    int totalNodes;
    double myIAT;

    std::map<int, std::vector<RouteInfo>> routeCache;

    // ── Registro de emisores que pasan por este nodo ─────────────────────
    // source → routeIdx que usa para llegar al destino
    std::set<int> knownEmitters;

    // Último nivel de congestión LOCAL reportado (para detectar cambios)
    // Por gate de salida: gate → último nivel enviado a los emisores
    std::map<int, int> lastReportedLevel;

    void findAllPaths(cTopology& topo,
                      cTopology::Node* current,
                      cTopology::Node* dest,
                      std::vector<int>& gatesPath,
                      std::vector<int>& nodesPath,
                      std::set<cTopology::Node*>& visited,
                      std::vector<RouteInfo>& result);

    int  chooseBestRouteIndex(const std::vector<RouteInfo>& routes) const;
    void handleFeedback(cMessage* fb);
    void handleDataPacket(Packet* pkt);
    void stampPath(Packet* pkt, const RouteInfo& route, int routeIdx);

    // Notifica a todos los emisores registrados sobre un cambio de congestión
    void broadcastCongestionChange(int level, int limitCount, int routeIdx,
                                    const std::set<int>& emitters);

    // Avisa al Lnk de salida correspondiente que ralentice (si somos emisor)
    void notifyLnkSlowdown(int gateIdx, int level);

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
Net::~Net() {}

void Net::initialize() {
    hopCountVector.setName("Cantidad de saltos");
    hopCountStats.setName("Saltos totales");

    myIndex = getParentModule()->getIndex();

    cModule* appMod = getParentModule()->getSubmodule("app");
    if (appMod->par("interArrivalTime").doubleValue() == 0) {
        return;
    }

    cTopology topo;
    topo.extractByNedTypeName(cStringTokenizer("Node").asVector());
    totalNodes = topo.getNumNodes();

    int dest = appMod->par("destination").intValue();

    cTopology::Node* thisNode = topo.getNodeFor(getParentModule());
    cTopology::Node* destNode = topo.getNode(dest);

    std::vector<RouteInfo> routes;
    std::vector<int>       gatesPath, nodesPath;
    std::set<cTopology::Node*> visited;

    findAllPaths(topo, thisNode, destNode, gatesPath, nodesPath, visited, routes);
    routeCache[dest] = routes;
    myIAT = appMod->par("interArrivalTime").doubleValue();

    std::cerr << "Node " << myIndex << ": " << routes.size()
       << " paths found to destination " << dest << "\n";
}

void Net::finish() {
    recordScalar("Promedio de saltos", hopCountStats.getMean());
}

// Esto es un DFS
void Net::findAllPaths(cTopology& topo,
                       cTopology::Node* current,
                       cTopology::Node* dest,
                       std::vector<int>& gatesPath,
                       std::vector<int>& nodesPath,
                       std::set<cTopology::Node*>& visited,
                       std::vector<RouteInfo>& result)
{
    visited.insert(current);

    if (current == dest) {
        RouteInfo r;
        r.gates      = gatesPath;
        r.nodeIds    = nodesPath;
        r.congestion = NONE;
        r.limitCount = 0;
        result.push_back(r);
        visited.erase(current);
        return;
    }

    for (int i = 0; i < current->getNumOutLinks(); i++) {
        cTopology::LinkOut* link     = current->getLinkOut(i);
        cTopology::Node*    neighbor = link->getRemoteNode();

        if (visited.find(neighbor) == visited.end()) {
            gatesPath.push_back(link->getLocalGate()->getIndex());
            nodesPath.push_back(neighbor->getModule()->getIndex());

            findAllPaths(topo, neighbor, dest, gatesPath, nodesPath, visited, result);

            gatesPath.pop_back();
            nodesPath.pop_back();
        }
    }

    visited.erase(current);
}

int Net::chooseBestRouteIndex(const std::vector<RouteInfo>& routes) const {
    int best = 0;
    for (int i = 1; i < (int)routes.size(); i++) {
        const RouteInfo& b = routes[best];
        const RouteInfo& r = routes[i];

        if (r.congestion < b.congestion) best = i;
        else if (r.congestion > b.congestion) continue;
        else if (r.congestion == LIMIT) {
            if (r.limitCount < b.limitCount) best = i;
            else if (r.limitCount > b.limitCount) continue;
        }
        if (r.gates.size() < b.gates.size()) best = i;
    }
    return best;
}

void Net::stampPath(Packet* pkt, const RouteInfo& route, int routeIdx) {
    int n = (int)route.gates.size();
    pkt->setPathArraySize(n);
    for (int i = 0; i < n; i++) {
        pkt->setPath(i, route.gates[i]);
    }
    pkt->setPathIndex(0);
    pkt->setRouteIndex(routeIdx);
}

// broadcastCongestionChange
// Manda feedback a todos los emisores registrados avisando el nuevo nivel.
// level y limitCount se calculan en Net a partir de la ocupación del buffer.
// emitters: conjunto de emisores a notificar (puede ser todos o solo uno nuevo)
void Net::broadcastCongestionChange(int level, int limitCount, int routeIdx,
                                    const std::set<int>& emitters) {
    if (emitters.empty()) return;

    cTopology topo;
    topo.extractByNedTypeName(cStringTokenizer("Node").asVector());
    cTopology::Node* thisNode = topo.getNodeFor(getParentModule());

    for (int emitter : emitters) {
        cTopology::Node* emitterNode = topo.getNode(emitter);
        topo.calculateUnweightedSingleShortestPathsTo(emitterNode);

        if (thisNode->getNumPaths() == 0) {
            std::cerr << "Node " << myIndex << ": no path to emitter " << emitter << "\n";
            continue;
        }

        cMessage* fb = new cMessage("feedback");
        fb->setKind(1);
        fb->addPar("origin")        = emitter;
        fb->addPar("reportingNode") = myIndex;
        fb->addPar("routeIdx")      = routeIdx;
        fb->addPar("level")         = level;
        fb->addPar("limitCount")    = limitCount;

        int gate = thisNode->getPath(0)->getLocalGate()->getIndex();
        send(fb, "toLnk$o", gate);

        std::cerr << "Node " << myIndex << ": notified emitter " << emitter
           << " level=" << level << "\n";
    }
}

// Si este nodo es emisor, avisa al Lnk de salida que ajuste su extraDelay.
void Net::notifyLnkSlowdown(int gateIdx, int level) {
    if (myIAT == 0) return;

    cMessage* slow = new cMessage("slowdown");
    slow->setKind(2);
    slow->addPar("congestionLevel") = level;
    slow->addPar("emitterIAT")      = myIAT;
    send(slow, "toLnk$o", gateIdx);

    std::cerr << "Node " << myIndex << ": sent slowdown to Lnk["
       << gateIdx << "] level=" << level << "\n";
}

void Net::handleFeedback(cMessage* fb) {
    int targetOrigin = (int)fb->par("origin").longValue();

    if (targetOrigin == myIndex) {
        int routeIdx = (int)fb->par("routeIdx").longValue();
        int level    = (int)fb->par("level").longValue();
        int limitCnt = (int)fb->par("limitCount").longValue();

        cModule* appMod = getParentModule()->getSubmodule("app");
        int dest = appMod->par("destination").intValue();

        if (routeCache.count(dest)) {
            auto& routes = routeCache[dest];
            if (routeIdx >= 0 && routeIdx < (int)routes.size()) {
                routes[routeIdx].congestion = (CongestionLevel)level;
                routes[routeIdx].limitCount = limitCnt;

                // Elegir la mejor ruta ahora y notificar al Lnk con su nivel real
                int bestIdx = chooseBestRouteIndex(routes);
                notifyLnkSlowdown(routes[bestIdx].gates[0], (int)routes[bestIdx].congestion);

                std::cerr << "Node " << myIndex << " updated route " << routeIdx
                   << " congestion=" << level << " limitCount=" << limitCnt << "\n";
            }
        }

        delete fb;
        return;
    }

    // No es para mí: reenviar hacia targetOrigin
    cTopology topo;
    topo.extractByNedTypeName(cStringTokenizer("Node").asVector());
    cTopology::Node* thisNode = topo.getNodeFor(getParentModule());
    cTopology::Node* origNode = topo.getNode(targetOrigin);
    topo.calculateUnweightedSingleShortestPathsTo(origNode);

    if (thisNode->getNumPaths() > 0) {
        int gate = thisNode->getPath(0)->getLocalGate()->getIndex();
        send(fb, "toLnk$o", gate);
    } else {
        std::cerr << "Node " << myIndex << ": no path to origin " << targetOrigin
           << ", dropping feedback\n";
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

    if (pkt->getPathArraySize() == 0) {
        int dest = pkt->getDestination();

        if (!routeCache.count(dest) || routeCache[dest].empty()) {
            std::cerr << "Node " << myIndex << ": no routes to " << dest << ", dropping\n";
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

    // ── Calcular nivel de congestión LOCAL desde Net ──────────────────────
    // Lnk solo expone bufferLength y bufferSize como parámetros observables.
    // Net interpreta la ocupación y decide el nivel.
    int currentLevel = NONE;
    int limitCount   = 0;
    cModule* lnkMod  = getParentModule()->getSubmodule("lnk", gate);
    if (lnkMod) {
        int bufLen  = lnkMod->par("bufferLength").intValue();
        int bufSize = lnkMod->par("bufferSize").intValue();
        float occ   = (bufSize > 0) ? (float)bufLen / (float)bufSize : 0.0f;

        if      (occ >= 0.95f) { currentLevel = LIMIT;  limitCount = 1; }
        else if (occ >= 0.80f) { currentLevel = MEDIUM; limitCount = 0; }
    }

    int routeIdx  = pkt->getRouteIndex();
    int lastLevel = lastReportedLevel.count(gate) ? lastReportedLevel[gate] : -1;

    // ── Registrar emisor; si es nuevo y hay congestión, avisarle ya ───────
    if (source != myIndex) {
        bool isNew = (knownEmitters.find(source) == knownEmitters.end());
        knownEmitters.insert(source);

        if (isNew && currentLevel > NONE) {
            // Solo notificar al recién llegado con el estado actual
            std::set<int> justNew = { source };
            broadcastCongestionChange(currentLevel, limitCount, routeIdx, justNew);
        }
    }

    // ── Si el nivel cambió, notificar a TODOS los emisores registrados ────
    if (currentLevel != lastLevel) {
        lastReportedLevel[gate] = currentLevel;
        broadcastCongestionChange(currentLevel, limitCount, routeIdx, knownEmitters);
    }

    send(pkt, "toLnk$o", gate);
}


void Net::handleMessage(cMessage* msg) {
    if (msg->getKind() == 1) {
        handleFeedback(msg);
    } else {
        handleDataPacket((Packet*)msg);
    }
}
