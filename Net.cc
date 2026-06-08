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

// ── Niveles de congestión (igual que antes) ───────────────────────────────────
enum CongestionLevel { NONE = 0, MEDIUM = 1, LIMIT = 2 };

// ── Representación del grafo ──────────────────────────────────────────────────
// Para Dijkstra necesitamos: dado un nodo vecino, qué gate local usamos.
// neighborGate[v] = gate local que conecta a v (solo vecinos directos).
// linkState[u]    = lista de vecinos de u (recibida via flooding).

struct NeighborInfo {
    int  node;  // índice del nodo vecino
    int  gate;  // gate local (solo válido para mis vecinos directos)
};

// ── Clase principal ───────────────────────────────────────────────────────────
class Net : public cSimpleModule {
private:
    // ── Estadísticas ──────────────────────────────────────────────────────────
    cOutVector hopCountVector;
    cStdDev    hopCountStats;

    // ── Identidad ─────────────────────────────────────────────────────────────
    int    myIndex;
    double myIAT;

    // ── Descubrimiento de vecinos (hello/echo) ────────────────────────────────
    std::set<int>         activeGates;        // gates con vecino confirmado
    std::map<int,int>     gateToNeighbor;     // gate → índice del vecino
    std::map<int,int>     neighborToGate;     // índice del vecino → gate local
    bool                  discoveryDone;
    int                   helloPending;
    cMessage* dijkstraTimer;   // self-message para Dijkstra diferido
    bool      dijkstraPending;

    // ── Link-state ────────────────────────────────────────────────────────────
    // lsdb[u] = set de vecinos de u (grafo no dirigido almacenado por aristas)
    std::map<int, std::set<int>> lsdb;
    int  lsdbExpected;   // cuántos nodos distintos esperamos ver
    bool routingReady;   // Dijkstra ya corrió
    std::set<int> lsdbReceived;  // origins ya procesados (reemplaza el visited-check)

    // ── Tabla de ruteo ────────────────────────────────────────────────────────
    // nextHop[dest]   = gate local por donde mandar paquetes a dest
    // edgeWeight[u][v]= peso de la arista (aumenta con congestión)
    std::map<int,int>              nextHopTable;   // dest → gate local
    std::map<int, std::map<int,double>> edgeWeight; // pesos para Dijkstra

    // ── Paquetes en espera ────────────────────────────────────────────────────
    std::queue<Packet*> pendingPackets;

    // ── Control de flujo (rescatado) ──────────────────────────────────────────
    // Guardamos el nivel de congestión reportado por gate local.
    // Cuando cambia, re-corremos Dijkstra con pesos actualizados y
    // notificamos al Lnk emisor (slowdown).
    std::map<int,int>              lastReportedLevel;   // gate → nivel
    std::map<int, std::set<int>>   knownEmittersOnGate; // gate → emisores conocidos

    std::map<int, std::queue<cPacket*>> pendingLS;  // gate ? cola de linkStates a enviar
    cMessage* lsFlushTimer;

    // ── Handlers ──────────────────────────────────────────────────────────────
    void handleHello(cMessage* msg);
    void handleEcho(cMessage* msg);

    void startLinkStateFlood();
    void handleLinkState(cMessage* msg);

    void runDijkstra();
    void flushPending();

    void handleDataPacket(Packet* pkt);
    void handleFeedback(cMessage* fb);

    // ── Helpers ───────────────────────────────────────────────────────────────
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

// ─────────────────────────────────────────────────────────────────────────────
// Ciclo de vida
// ─────────────────────────────────────────────────────────────────────────────

Net::Net() {}

Net::~Net() {
    cancelAndDelete(dijkstraTimer);
    cancelAndDelete(lsFlushTimer);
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

    myIndex      = getParentModule()->getIndex();
    myIAT        = 0.0;
    discoveryDone = false;
    helloPending  = 0;
    lsdbExpected  = 0;
    lsFlushTimer = new cMessage("lsFlushTimer");
    routingReady  = false;
    dijkstraTimer   = new cMessage("dijkstraTimer");
    dijkstraPending = false;

    int numGates = gateSize("toLnk$o");
    cModule* parent = getParentModule();

    for (int g = 0; g < numGates; g++) {
        cModule* lnkMod = getParentModule()->getSubmodule("lnk", g);
        if (!lnkMod) continue;

        // Verificar si el gate externo del nodo tiene conexión
        // usando el gate del lnk que sale hacia afuera del nodo
        bool hasExternal = lnkMod->gate("toOut$o")->getNextGate() != nullptr
                           && lnkMod->gate("toOut$o")->getNextGate()->getNextGate() != nullptr;

        if (!hasExternal) {
            lnkMod->par("connected") = false;
            continue;
        }

        cPacket* hello = new cPacket("hello");
        hello->setKind(5);
        hello->setByteLength(16);
        hello->addPar("fromGate") = g;
        hello->addPar("fromNode") = myIndex;
        send(hello, "toLnk$o", g);
        helloPending++;
    }

    if (helloPending == 0) {
        discoveryDone = true;
        startLinkStateFlood();
    }
}

void Net::finish() {
    recordScalar("Promedio de saltos", hopCountStats.getMean());
}

// ─────────────────────────────────────────────────────────────────────────────
// Descubrimiento de vecinos (hello / echo) — igual que antes
// ─────────────────────────────────────────────────────────────────────────────

void Net::handleHello(cMessage* msg) {
    int inGate   = msg->getArrivalGate()->getIndex();
    int fromNode = (int)msg->par("fromNode").longValue();

    // Registrar quién está al otro lado de este gate
    gateToNeighbor[inGate] = fromNode;
    neighborToGate[fromNode] = inGate;

    cPacket* echo = new cPacket("echo");
    echo->setKind(6);
    echo->setByteLength(16);
    echo->addPar("fromGate") = (int)msg->par("fromGate").longValue();
    echo->addPar("fromNode") = myIndex;
    send(echo, "toLnk$o", inGate);
    delete msg;
}

void Net::handleEcho(cMessage* msg) {
    // El gate correcto es por donde llegó el echo (nuestro gate local hacia ese vecino),
    // NO el fromGate del mensaje (que es el gate local del vecino remoto).
    int g        = msg->getArrivalGate()->getIndex();
    int neighbor = (int)msg->par("fromNode").longValue();

    activeGates.insert(g);
    gateToNeighbor[g]        = neighbor;
    neighborToGate[neighbor] = g;

    helloPending--;
    std::cerr << "[DBG-ECHO] Node " << myIndex << ": echo from node " << neighbor
              << " arrived on gate " << g << ", helloPending=" << helloPending << "\n";
    delete msg;

    if (helloPending == 0) {
        discoveryDone = true;
        std::cerr << "[DBG-ECHO] Node " << myIndex << ": discovery DONE. activeGates={";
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

// ─────────────────────────────────────────────────────────────────────────────
// Fase 2: Link-State flood
// Cada nodo difunde un mensaje chico: "yo soy X, mis vecinos son {a,b,c}"
// Se hace flooding con visited-set para no loopearse.
// kind=7 reservado para link-state.
// ─────────────────────────────────────────────────────────────────────────────

void Net::startLinkStateFlood() {
    std::string neighborList = "";
    for (auto& kv : neighborToGate)
        neighborList += std::to_string(kv.first) + ",";

    std::cerr << "[DBG-LS] Node " << myIndex << ": startLinkStateFlood neighborList=" << neighborList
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
        pendingLS[g].push(ls);  // ? encolar en lugar de send directo
    }

    if (!activeGates.empty() && !lsFlushTimer->isScheduled())
        scheduleAt(simTime(), lsFlushTimer);

    if (activeGates.empty()) routingReady = true;
}

void Net::handleLinkState(cMessage* msg) {
    int origin = (int)msg->par("origin").longValue();

    // Chequear si ya procesé este origen (yo mismo o duplicado)
    if (origin == myIndex || lsdbReceived.count(origin)) {
        delete msg;
        return;
    }
    lsdbReceived.insert(origin);
    std::cerr << "[DBG-LS] Node " << myIndex << ": received LS from origin=" << origin
              << " lsdbReceived.size=" << lsdbReceived.size() << "\n";

    // Parsear vecinos e insertar en LSDB
    std::string neighbors = msg->par("neighbors").stringValue();
    std::set<int>& nb = lsdb[origin];
    size_t pos = 0;
    while (pos < neighbors.size()) {
        size_t comma = neighbors.find(',', pos);
        if (comma == std::string::npos) break;
        nb.insert(std::stoi(neighbors.substr(pos, comma - pos)));
        pos = comma + 1;
    }

    // Reenviar a todos menos por donde vino — ANTES de tocar los timers
    int inGate = msg->getArrivalGate()->getIndex();
    for (int g : activeGates) {
        if (g == inGate) continue;
        cPacket* dup = (cPacket*)msg->dup();
        pendingLS[g].push(dup);
    }
    delete msg;

    // Asegurar que el lsFlushTimer drene la cola aunque ya haya terminado
    if (!lsFlushTimer->isScheduled())
        scheduleAt(simTime() + SimTime(1, SIMTIME_NS), lsFlushTimer);

    // Debounce Dijkstra con margen holgado para que el flooding complete.
    // Con delay=100us/hop y ~10 hops de diámetro el flooding tarda ~10ms.
    // 50ms garantiza que todos los LS llegaron antes de correr Dijkstra.
    if (dijkstraTimer->isScheduled()) cancelEvent(dijkstraTimer);
    scheduleAt(simTime() + 0.050, dijkstraTimer);
    dijkstraPending = true;
}

// ─────────────────────────────────────────────────────────────────────────────
// Dijkstra local
// Pesos de aristas: 1.0 base + penalización por congestión reportada.
// La penalización se aplica sobre el gate local que sale hacia ese vecino.
// ─────────────────────────────────────────────────────────────────────────────

void Net::runDijkstra() {
    std::cerr << "[DBG-DIJKSTRA] Node " << myIndex << ": running Dijkstra, lsdb.size="
              << lsdb.size() << " lsdbReceived.size=" << lsdbReceived.size() << "\n";
    // Construir grafo desde LSDB
    // dist[v], prev[v] = nodo previo en el camino más corto
    const double INF = 1e18;
    std::map<int,double> dist;
    std::map<int,int>    prev;

    // Inicializar todos los nodos conocidos
    for (auto& kv : lsdb) {
        dist[kv.first] = INF;
        prev[kv.first] = -1;
        for (int nb : kv.second) {
            dist[nb] = INF;
            prev[nb] = -1;
        }
    }
    dist[myIndex] = 0.0;

    // Priority queue: (dist, nodo)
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
            // Peso de arista u→v:
            // Si u == myIndex, miramos la congestión del gate local hacia v.
            // Para el resto de aristas, peso = 1.0 (no tenemos info local).
            double w = 1.0;
            if (u == myIndex && neighborToGate.count(v)) {
                int g = neighborToGate[v];
                int lvl = lastReportedLevel.count(g) ? lastReportedLevel[g] : 0;
                if      (lvl == LIMIT)  w = 10.0;  // fuerte penalización
                else if (lvl == MEDIUM) w = 3.0;
            }
            // Penalización también si v es vecino y reportó congestión
            // (el peso va en la arista de salida de myIndex, lo de arriba alcanza)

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
        while (prev[cur] != -1 && prev[cur] != myIndex) {
            cur = prev[cur];
        }
        // Ahora cur es el primer salto desde myIndex
        // (prev[cur] == myIndex, o cur == myIndex si es vecino directo)
        if (prev[cur] == myIndex && neighborToGate.count(cur)) {
            nextHopTable[node] = neighborToGate[cur];
        }
        // Si prev[cur] == -1 y cur != myIndex: inalcanzable, no agregar
    }

    std::cerr << "Node " << myIndex << ": Dijkstra done, "
              << nextHopTable.size() << " destinations reachable\n";
}

void Net::flushPending() {
    while (!pendingPackets.empty()) {
        Packet* pkt = pendingPackets.front();
        pendingPackets.pop();
        handleDataPacket(pkt);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Ruteo de paquetes de datos
// Sin path array: cada nodo consulta su nextHopTable salto a salto.
// El campo path[] del paquete ya no se usa para rutas completas;
// lo mantenemos vacío (pathArraySize=0) para no romper la estructura.
// ─────────────────────────────────────────────────────────────────────────────

void Net::handleDataPacket(Packet* pkt) {
    int dest   = pkt->getDestination();
    int source = pkt->getSource();

    // Llegó a destino
    if (dest == myIndex) {
        hopCountVector.record(pkt->getHopCount());
        hopCountStats.collect(pkt->getHopCount());
        send(pkt, "toApp$o");
        return;
    }

    // Paquete propio sin ruta todavía: encolar
    if (source == myIndex && !routingReady) {
        pendingPackets.push(pkt);
        std::cerr << "Node " << myIndex << ": routing not ready, queuing packet to "
                  << dest << "\n";
        return;
    }

    // Buscar next-hop
    if (!nextHopTable.count(dest)) {
        std::cerr << "Node " << myIndex << ": no route to " << dest << ", dropping\n";
        delete pkt;
        return;
    }

    int gate = nextHopTable[dest];
    pkt->setHopCount(pkt->getHopCount() + 1);

    if (par("congestionControl").boolValue()) {
        // ── Registrar emisor ANTES de insertar para detectar novedad ──────────
        bool isNew = (knownEmittersOnGate[gate].count(source) == 0);
        knownEmittersOnGate[gate].insert(source);

        int limitCount   = 0;
        int currentLevel = congestionLevelOf(gate, limitCount);
        int lastLevel    = lastReportedLevel.count(gate) ? lastReportedLevel[gate] : -1;

        // Disparar feedback si cambió el nivel O si llegó un emisor nuevo con congestión activa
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
// ─────────────────────────────────────────────────────────────────────────────
// Control de flujo — rescatado y adaptado
// El feedback ya no lleva routeIdx (no hay rutas enumeradas).
// Lleva el gate del nodo reportante para que el emisor actualice los pesos
// y re-corra Dijkstra si lo necesita.
// ─────────────────────────────────────────────────────────────────────────────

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
    // Para llegar al emisor usamos nuestra nextHopTable (ya tenemos rutas).
    // Si el emisor SOY YO, proceso directo.
    if (emitter == myIndex) {
        // Actualizar el peso de la arista hacia el vecino que está en ese gate
        // (si es un gate de otro nodo, no tenemos el vecino directo; ignorar)
        recomputeAndNotify();
        return;
    }

    if (!nextHopTable.count(emitter)) {
        std::cerr << "Node " << myIndex << ": no route to emitter "
                  << emitter << ", dropping feedback\n";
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
        // Soy el emisor: actualizar pesos y re-rutear
        // El feedback nos dice que algún gate intermedio tiene congestión.
        // Actualizamos el nivel reportado para el gate de SALIDA de este nodo
        // hacia el siguiente salto al destino (eso es lo que podemos controlar).
        cModule* appMod = getParentModule()->getSubmodule("app");
        int dest = appMod->par("destination").intValue();

        if (nextHopTable.count(dest)) {
            int outGate = nextHopTable[dest];
            // Actualizar nivel percibido en nuestra salida hacia ese destino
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

    // No soy el emisor: reenviar
    if (nextHopTable.count(targetEmitter)) {
        send(fb, "toLnk$o", nextHopTable[targetEmitter]);
    } else {
        std::cerr << "Node " << myIndex << ": no route to emitter "
                  << targetEmitter << ", dropping feedback\n";
        delete fb;
    }
}

void Net::recomputeAndNotify() {
    if (dijkstraTimer->isScheduled())
        cancelEvent(dijkstraTimer);
    scheduleAt(simTime() + 0.001, dijkstraTimer);
    dijkstraPending = true;
}

// ─────────────────────────────────────────────────────────────────────────────
// Dispatcher
// kind=0  datos
// kind=1  feedback de congestión
// kind=5  hello (vecino nos saluda)
// kind=6  echo  (respuesta a nuestro hello)
// kind=7  link-state flood
// ─────────────────────────────────────────────────────────────────────────────

void Net::handleMessage(cMessage* msg) {
    if (msg == dijkstraTimer) {
           dijkstraPending = false;
           runDijkstra();
           std::cerr << "[DBG-DIJKSTRA] Node " << myIndex << ": nextHopTable.size="
                     << nextHopTable.size() << " routingReady=" << routingReady << "\n";
           if (!routingReady && !nextHopTable.empty()) {
               routingReady = true;
               std::cerr << "[DBG-DIJKSTRA] Node " << myIndex << ": routingReady=TRUE, flushing "
                         << pendingPackets.size() << " pending packets\n";
               flushPending();
           } else if (!routingReady && nextHopTable.empty()) {
               std::cerr << "[DBG-DIJKSTRA] Node " << myIndex
                         << ": WARNING nextHopTable is EMPTY, routing NOT ready\n";
           }
           // Notificar slowdown si somos emisor
           cModule* appMod = getParentModule()->getSubmodule("app");
           if (appMod && appMod->par("interArrivalTime").doubleValue() > 0) {
               int dest = appMod->par("destination").intValue();
               if (nextHopTable.count(dest)) {
                   int outGate = nextHopTable[dest];
                   int level = lastReportedLevel.count(outGate)
                               ? lastReportedLevel[outGate] : NONE;
                   notifyLnkSlowdown(outGate, level);
               }
           }
           return;
       }

    else if (msg == lsFlushTimer) {
        // Mandar un mensaje por cada gate que tenga pendientes (uno por gate por tick)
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
            std::cerr << "Node " << myIndex << ": unknown kind="
                      << msg->getKind() << ", dropping\n";
            delete msg;
            break;
    }
}
