# Watchdog M1 — Bully + supervisión mutua: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Binario `watchdog` con elección de líder bully (TCP), supervisión mutua por heartbeats UDP entre 3 réplicas, y logs estructurados de todo el proceso — sin acciones correctivas.

**Architecture:** Paquete `src/watchdog/` con cuatro unidades: `protocol` (codecs binarios sobre `common/binio`), `PeerTracker` (máquina de estados de peers vivos/sospechados/caídos), `Heartbeat` (transporte UDP con pinger por peer y receiver único), `Election` (state machine bully serializada por channels). Un orquestador `Watchdog` las conecta y emite los logs del vocabulario del spec. Réplicas cableadas en `scripts/gen_scenario.py` vía `WATCHDOG_QUANTITY`.

**Tech Stack:** Go 1.27 (stdlib únicamente: `net`, `sync`, `sync/atomic`, `log/slog`, `os/signal`), `common/binio` para serialización, Docker Compose para la demo.

**Spec:** `docs/superpowers/specs/2026-11-25-watchdog-m1-bully-heartbeats-design.md`

## Global Constraints

- Todo el código Go nuevo vive bajo `src/` (módulo `tp-wikimedia`); tests con `go test` estándar, sin dependencias nuevas.
- Config por env vars con el patrón `getEnvOrDefault` + `time.ParseDuration` (referencia: `src/chaos_monkey/main.go`).
- Logs con `slog` vía `common/logging.Init("watchdog", id)`; nombres de eventos exactos del spec (`WD_ELECTION_STARTED`, `WD_LEADER_CHANGED`, etc.).
- Ninguna espera con `time.Sleep` en el camino de eventos: `select` sobre `time.Timer`/`time.Ticker` + channels + `ctx.Done()`.
- Tests deben pasar con `go test -race ./watchdog/...` (desde `src/`).
- Healthcheck: `ready.Mark()` (`common/ready`) una vez arriba el listener; el binario se agrega al build de `src/Dockerfile`.
- El watchdog **no monta** el socket de Docker en M1 ni toca contenedores.
- M1 usa un único puerto `WD_CONTROL_PORT` (default 9101) para TCP (bully) y UDP (heartbeats): UDP y TCP no colisionan en el mismo número de puerto. Es la simplificación que el spec §3.1 ya anticipa ("puede coincidir con el de control").

## Review Focus

1. Datagrama UDP malformado o corto en el puerto de heartbeats → descartado sin panic (test en Task 1 y Task 4).
2. Pong con `seq` viejo (stale, de un ping anterior) → ignorado, no cuenta como respuesta (test en Task 4).
3. Dos elecciones bully simultáneas (dos miembros disparan a la vez) → un único coordinador al final (test en Task 5).
4. Conexión TCP cortada a mitad de un mensaje de elección → error de lectura manejado, la elección continúa por timeout (test en Task 5).
5. Watchdog que se reincorpora estando ya elegido un coordinador → entra en observador, **no** roba el liderazgo; si no hay coordinador, lanza elección al vencer el período (test en Task 5).

---

### Task 1: `protocol` — codecs de mensajes heartbeat y bully

**Files:**
- Create: `src/watchdog/protocol/protocol.go`
- Test: `src/watchdog/protocol/protocol_test.go`

**Interfaces:**
- Consumes: `common/binio` (`NewWriter`/`NewReader`, `WriteByte`/`WriteUint32`, `ReadByte`/`ReadUint32`, `Reader.Err()`).
- Produces (todo lo que usan las Tasks 3–6):

```go
package protocol

type MsgType byte

const (
    MsgPing MsgType = iota + 1
    MsgPong
    MsgElection
    MsgOK
    MsgCoordinator
)

const Magic byte = 0x57 // 'W'

type Ping struct {
    Type     MsgType
    Seq      uint32
    SenderID uint8
}

type Pong struct {
    Type         MsgType
    Seq          uint32
    SenderID     uint8
    Generation   uint32
    HeartbeatSeq uint32
}

type Control struct {
    Type   MsgType // MsgElection | MsgOK | MsgCoordinator
    FromID uint8
}

func EncodePing(p Ping) []byte
func DecodePing(data []byte) (Ping, error)
func EncodePong(p Pong) []byte
func DecodePong(data []byte) (Pong, error)
func EncodeControl(c Control) []byte
func DecodeControl(data []byte) (Control, error)
func MsgTypeOf(data []byte) (MsgType, error) // valida magic, devuelve el tipo

// Frames TCP con prefijo de largo uint32 big-endian (para los mensajes Control):
func WriteFrame(w io.Writer, payload []byte) error
func ReadFrame(r io.Reader) ([]byte, error)
```

Formato wire UDP: `[magic:1][type:1][campos big-endian]` (Ping: seq uint32 + sender uint8; Pong: seq uint32 + sender uint8 + generation uint32 + heartbeatSeq uint32; Control: from uint8). Todo encode/decode usa `binio.Writer`/`binio.Reader`.

- [ ] **Step 1: Write the failing test**

`src/watchdog/protocol/protocol_test.go`: tests `TestPingRoundTrip`, `TestPongRoundTrip`, `TestControlRoundTrip` (encode → decode → igual al original), `TestDecodePingRejectsBadMagic` (primer byte distinto de `Magic` → error), `TestDecodePongTruncated` (payload de 3 bytes → error, no panic), `TestMsgTypeOf` (devuelve el tipo correcto para ping/pong/control), `TestFrameRoundTrip` (`WriteFrame` + `ReadFrame` sobre `bytes.Buffer` → payload idéntico), `TestReadFrameTruncated` (stream cortado → error).

- [ ] **Step 2: Run test to verify it fails**

Run: `cd src && go test ./watchdog/protocol/ -v`
Expected: FAIL (paquete no existe / símbolos indefinidos)

- [ ] **Step 3: Implement the codecs**

Crear `src/watchdog/protocol/protocol.go` con las firmas de arriba. Decode valida magic primero y devuelve error envuelto con contexto (`fmt.Errorf("decoding ping: %w", ...)`). `ReadFrame` usa `io.ReadFull` para el prefijo y el payload; un stream cortado devuelve error.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd src && go test ./watchdog/protocol/ -v`
Expected: PASS (8 tests)

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/protocol/
git commit -m "feat(watchdog): codecs de mensajes heartbeat y bully"
```

---

### Task 2: Config del watchdog por env vars

**Files:**
- Create: `src/watchdog/config.go`
- Test: `src/watchdog/config_test.go`

**Interfaces:**
- Produces:

```go
type Config struct {
    ID                int
    Peers             map[int]string // id -> host (sin puerto)
    HeartbeatInterval time.Duration  // WD_HEARTBEAT_INTERVAL, default 2s
    HeartbeatTimeout  time.Duration  // WD_HEARTBEAT_TIMEOUT, default 1s
    MissedPings       int            // WD_MISSED_PINGS, default 3
    ElectionTimeout   time.Duration  // WD_ELECTION_TIMEOUT, default 5s
    RejoinObserver    time.Duration  // WD_REJOIN_OBSERVER_PERIOD, default 10s
    ControlPort       int            // WD_CONTROL_PORT, default 9101 (TCP y UDP)
}

func LoadConfig() (Config, error)
```

`WD_PEERS` es CSV de `host` (ej. `watchdog_1,watchdog_2,watchdog_3`); los IDs se derivan del sufijo numérico del hostname (`watchdog_2` → 2). `WD_ID` y `WD_PEERS` son requeridas; el resto tiene default. Errores de parseo con el nombre de la variable en el mensaje (estilo `chaos_monkey`).

- [ ] **Step 1: Write the failing test**

`config_test.go` (con `t.Setenv`): `TestLoadConfigDefaults` (setea solo `WD_ID=2` y `WD_PEERS`, verifica todos los defaults y que `Peers` mapea `{1:"watchdog_1", 2:"watchdog_2", 3:"watchdog_3"}`), `TestLoadConfigMissingID` (sin `WD_ID` → error), `TestLoadConfigBadDuration` (`WD_HEARTBEAT_INTERVAL=xx` → error que menciona la variable), `TestLoadConfigBadPeerName` (`WD_PEERS=foo` sin sufijo numérico → error).

- [ ] **Step 2: Run test to verify it fails**

Run: `cd src && go test ./watchdog/ -run TestLoadConfig -v`
Expected: FAIL (`LoadConfig` no definido)

- [ ] **Step 3: Implement `LoadConfig`**

Crear `config.go` con `getEnvOrDefault` (copiar el helper de `chaos_monkey/main.go`), parseo de durations con `time.ParseDuration`, y parseo del CSV de peers extrayendo el ID numérico del hostname (regex `^.+_(\d+)$` o `strings.LastIndex(host, "_")` + `strconv.Atoi`).

- [ ] **Step 4: Run test to verify it passes**

Run: `cd src && go test ./watchdog/ -run TestLoadConfig -v`
Expected: PASS (4 tests)

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/config.go src/watchdog/config_test.go
git commit -m "feat(watchdog): config por env vars con defaults"
```

---

### Task 3: `PeerTracker` — máquina de estados de supervisión

**Files:**
- Create: `src/watchdog/peer.go`
- Test: `src/watchdog/peer_test.go`

**Interfaces:**
- Produces:

```go
type PeerEventKind int

const (
    PeerSuspected PeerEventKind = iota + 1
    PeerDown
    PeerUp
)

type PeerEvent struct {
    Kind           PeerEventKind
    PeerID         int
    Missed         int    // pings perdidos acumulados (suspected/down)
    Generation     uint32 // generation del pong que lo revive (up)
    PrevGeneration uint32 // generation previa conocida (up)
}

type PeerTracker struct { /* peers map[int]*peerState, missedThreshold int */ }

func NewPeerTracker(missedThreshold int, peerIDs []int) *PeerTracker
func (t *PeerTracker) HandlePong(peerID int, generation uint32) []PeerEvent
func (t *PeerTracker) HandleTimeout(peerID int) []PeerEvent
func (t *PeerTracker) IsDown(peerID int) bool
func (t *PeerTracker) DownPeers() []int
```

Semántica: peer arranca vivo (`missed=0`, generation desconocida=0). `HandleTimeout`: `missed++`; si `missed==1` → `[PeerSuspected]`; si `missed==missedThreshold` → `[PeerDown]` (una sola vez); si ya está down → `nil`. `HandlePong`: resetea `missed`; guarda generation; si estaba down → `[PeerUp]` con `Generation`/`PrevGeneration`; si no → `nil`. No es concurrent-safe a propósito: lo maneja una sola goroutine (el orquestador), documentado en el comentario del tipo.

- [ ] **Step 1: Write the failing test**

`peer_test.go`: `TestPeerSuspectedOnFirstMiss` (1 timeout → 1 evento suspected), `TestPeerDownAtThreshold` (3 timeouts con threshold 3 → down exactamente una vez; el 4to timeout → nil), `TestPeerUpOnPongAfterDown` (down → pong → evento up con ambas generations), `TestPongResetsMissed` (2 timeouts → pong → 2 timeouts → suspected de nuevo, no down), `TestGenerationTracked` (pongs con generation distinta actualizan el valor interno; verificar vía un segundo down/up que reporta `PrevGeneration` correcta), `TestIsDownAndDownPeers`.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd src && go test ./watchdog/ -run TestPeer -v`
Expected: FAIL (`PeerTracker` no definido)

- [ ] **Step 3: Implement `PeerTracker`**

Crear `peer.go` con la struct y los métodos de arriba. Struct interna por peer: `{missed int, down bool, generation uint32}`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd src && go test ./watchdog/ -run TestPeer -v`
Expected: PASS (6 tests)

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/peer.go src/watchdog/peer_test.go
git commit -m "feat(watchdog): maquina de estados de peers (sospechoso/caido/recuperado)"
```

---

### Task 4: `Heartbeat` — transporte UDP (pinger por peer + receiver único)

**Files:**
- Create: `src/watchdog/heartbeat.go`
- Test: `src/watchdog/heartbeat_test.go`

**Interfaces:**
- Consumes: Task 1 (`protocol.Ping/Pong`, encode/decode, `MsgTypeOf`).
- Produces:

```go
type Heartbeat struct { /* conn *net.UDPConn, pending sync.Map (seq uint32 -> chan protocol.Pong), generation uint32, selfID int, hbSeq atomic.Uint32 */ }

func ListenHeartbeat(port int, selfID int, generation uint32) (*Heartbeat, error)
// Serve: loop de lectura. Ping entrante -> responde Pong de inmediato
// (mismo seq, su generation, su heartbeatSeq). Pong entrante -> lo rutea
// al waiter pendiente por Seq (sync.Map); sin waiter -> se descarta.
// Datagrama inválido -> slog.Debug y continúa. Sale por ctx.Done().
func (h *Heartbeat) Serve(ctx context.Context) error

// Ping: envía Ping a addr y espera el Pong con el mismo seq.
// Devuelve error en timeout o ctx cancelado. Limpia el waiter siempre.
func (h *Heartbeat) Ping(ctx context.Context, addr string, timeout time.Duration) (protocol.Pong, error)
```

- [ ] **Step 1: Write the failing test**

`heartbeat_test.go` (todo en loopback UDP, puertos 0 → `conn.LocalAddr()`): `TestPingPongLoopback` (dos `Heartbeat`, A pinea a B → recibe Pong con `SenderID` de B y generation de B), `TestPingTimeout` (ping a puerto sin listener → error en ~timeout), `TestStalePongIgnored` (pong con seq desconocido llega al socket → no rompe nada; el ping siguiente funciona), `TestMalformedDatagramIgnored` (bytes random al socket → el loop sigue vivo y un ping posterior responde), `TestServeStopsOnContextCancel` (cancel → `Serve` retorna sin error colgante).

- [ ] **Step 2: Run test to verify it fails**

Run: `cd src && go test ./watchdog/ -run TestPing -v && go test ./watchdog/ -run 'TestStale|TestMalformed|TestServe' -v`
Expected: FAIL (`Heartbeat` no definido)

- [ ] **Step 3: Implement `Heartbeat`**

Crear `heartbeat.go`. `ListenHeartbeat` hace `net.ListenUDP` en `:port`. `Ping` genera seq con `hbSeq.Add(1)`, registra `pending.Store(seq, ch)`, escribe el datagrama, y espera con `select` sobre el chan, `time.NewTimer(timeout)` y `ctx.Done()`; `defer pending.Delete(seq)`. `Serve` usa `ReadFromUDP` con deadline corto o close-on-ctx (cerrar el conn en `ctx.Done()` vía goroutine watcher es aceptable) y despacha según `MsgTypeOf`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd src && go test -race ./watchdog/ -run 'TestPing|TestStale|TestMalformed|TestServe' -v`
Expected: PASS (5 tests), sin data races

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/heartbeat.go src/watchdog/heartbeat_test.go
git commit -m "feat(watchdog): transporte UDP de heartbeats con receiver unico"
```

---

### Task 5: `Election` — state machine bully sobre TCP

**Files:**
- Create: `src/watchdog/election.go`
- Test: `src/watchdog/election_test.go`

**Interfaces:**
- Consumes: Task 1 (`protocol.Control`, `EncodeControl`/`DecodeControl`, `WriteFrame`/`ReadFrame`).
- Produces:

```go
type ElectionEventKind int

const (
    ElectionStarted ElectionEventKind = iota + 1
    ElectionOKSent
    ElectionOKRecv
    CoordinatorAnnounced
    LeaderChanged
    ObserverEntered
)

type ElectionEvent struct {
    Kind      ElectionEventKind
    Reason    string // "startup" | "coordinator_down" | "election_recv" | "observer_expired"
    PeerID    int    // from/to según el evento
    OldLeader int
    NewLeader int
    Period    time.Duration // ObserverEntered
}

type Election struct { /* id, listenAddr, peers map[int]string, timeouts, events chan, coordinatorDown chan struct{} (cap 1) */ }

func NewElection(id int, listenAddr string, peers map[int]string, electionTimeout, rejoinObserver time.Duration) *Election
func (e *Election) Run(ctx context.Context) error   // listener TCP + loop de la máquina de estados
func (e *Election) NotifyCoordinatorDown()          // no bloqueante; lo llama el orquestador
func (e *Election) Events() <-chan ElectionEvent
func (e *Election) Leader() int                     // 0 si no hay coordinador
```

Semántica bully (spec 3.3): al arrancar entra en observador (`ObserverEntered`, timer de `rejoinObserver`); si vence sin coordinador → elección. Elección: manda ELECTION a todos los IDs mayores por TCP (frame `protocol.Control`); si recibe algún OK dentro de `electionTimeout` → espera COORDINATOR otro `electionTimeout`; si vence → reintenta la elección. Si nadie responde OK → se proclama: manda COORDINATOR a todos, fija leader=self, emite `CoordinatorAnnounced` + `LeaderChanged`. Al recibir ELECTION de un ID menor: responde OK (`ElectionOKSent`) y dispara su propia elección (si no hay una en curso). Al recibir COORDINATOR: fija leader (`ElectionOKRecv` es solo para OKs; COORDINATOR emite `CoordinatorAnnounced` y `LeaderChanged` si cambió). `NotifyCoordinatorDown` solo dispara elección si el líder actual es el caído (el orquestador filtra). Un solo goroutine dueño del estado; el server TCP encola mensajes entrantes en un channel interno.

- [ ] **Step 1: Write the failing test**

`election_test.go` (3 instancias en `127.0.0.1:0`, timeouts cortos: election 200ms, observer 50ms; helper `waitLeader(t, e, want)` que polea `Leader()` con deadline): `TestSingleLeaderElected` (3 nodos → todos reportan `Leader()==3`), `TestReelectionOnLeaderDeath` (cancel ctx del nodo 3 → en los otros dos `Leader()==2`), `TestRejoinDoesNotStealLeadership` (levantar de nuevo el nodo 3 con observer largo → sigue líder el 2; emite `ObserverEntered`), `TestRejoinElectsWhenNoCoordinator` (levantar solo el nodo 3 con observer 50ms → al vencer, se auto-elige), `TestSimultaneousElections` (dos nodos arrancan elección a la vez → termina con un único líder y ambos coinciden), `TestElectionEventsEmitted` (el stream de eventos contiene `ElectionStarted`, `ElectionOKSent`/`ElectionOKRecv` y `CoordinatorAnnounced` en una elección a 3), `TestTruncatedTCPMessageTolerated` (conexión que escribe medio frame y cierra → el nodo sigue operativo y la elección en curso termina).

- [ ] **Step 2: Run test to verify it fails**

Run: `cd src && go test ./watchdog/ -run 'TestSingle|TestReelection|TestRejoin|TestSimultaneous|TestElection|TestTruncated' -v`
Expected: FAIL (`Election` no definido)

- [ ] **Step 3: Implement `Election`**

Crear `election.go`. Server TCP: `net.Listen`, acepta conexiones en goroutines que leen frames (`protocol.ReadFrame` + `DecodeControl`) y los mandan a un channel interno `inbox`. El loop principal es un `select` sobre: `inbox`, `e.coordinatorDown`, timer de observador, timers de elección, `ctx.Done()`. Timers con `time.NewTimer` y `Stop()` cuidadoso (sin sleeps). En shutdown (ctx): cerrar listener y conexiones.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd src && go test -race ./watchdog/ -run 'TestSingle|TestReelection|TestRejoin|TestSimultaneous|TestElection|TestTruncated' -v`
Expected: PASS (7 tests), sin data races

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/election.go src/watchdog/election_test.go
git commit -m "feat(watchdog): eleccion de lider bully sobre TCP con modo observador"
```

---

### Task 6: Orquestador `Watchdog` + logging del vocabulario del spec

**Files:**
- Create: `src/watchdog/watchdog.go`
- Test: `src/watchdog/watchdog_test.go`

**Interfaces:**
- Consumes: Tasks 2–5 (`Config`, `PeerTracker`, `Heartbeat`, `Election`).
- Produces:

```go
type Watchdog struct { /* cfg Config, hb *Heartbeat, tracker *PeerTracker, election *Election */ }

func New(cfg Config) *Watchdog
func (w *Watchdog) Run(ctx context.Context) error // levanta todo, marca ready, bloquea hasta ctx
func (w *Watchdog) Leader() int                   // delega en election.Leader(); 0 si no hay
```

`Run`: crea `ListenHeartbeat(cfg.ControlPort, cfg.ID, generation)` (generation = 1 en M1; el incremento por arranque llega en M2), lanza `Serve`, un pinger por peer (`Peer.Addr + ":" + port`), lanza `Election` (peers con puerto TCP `cfg.ControlPort`), consume `election.Events()` y los eventos del tracker, y loguea con `slog` usando **exactamente** estos nombres de evento (campo `event`):

- `WD_STARTED` {id, peers}
- `WD_PEER_SUSPECTED` {peer_id, missed}
- `WD_PEER_DOWN` {peer_id}
- `WD_PEER_UP` {peer_id, generation, prev_generation}
- `WD_ELECTION_STARTED` {reason, initiator}
- `WD_ELECTION_OK_SENT` {to_id}
- `WD_ELECTION_OK_RECV` {from_id}
- `WD_LEADER_CHANGED` {old_leader, new_leader}
- `WD_COORDINATOR_ANNOUNCED` {leader_id}
- `WD_REJOIN_OBSERVER` {period}
- `WD_HEARTBEAT` (nivel debug) {peer_id, seq}

Regla de disparo: cuando el tracker reporta `PeerDown` para el peer que es el líder actual (`election.Leader()`), llamar `election.NotifyCoordinatorDown()`. `ready.Mark()` una vez arriba el listener UDP (mismo patrón que `chaos_monkey/main.go`).

- [ ] **Step 1: Write the failing test**

`watchdog_test.go`: `TestWatchdogEndToEnd` — levantar 3 `Watchdog` en loopback (config con `ControlPort` distinto por instancia, puertos UDP también distintos: el test necesita puertos libres; usar `ControlPort=0` no sirve porque los peers necesitan conocerlo, así que el helper elige 3 puertos libres con `net.Listen("udp", ":0")` y los cierra antes de usarlos). Verificar: los 3 convergen a líder 3 (vía `w.Leader()`), y cancelar el líder provoca re-elección a 2 en los sobrevivientes. `TestWatchdogLogsEvents` — con un `slog` handler de test que captura records, verificar que aparecen `WD_STARTED`, `WD_COORDINATOR_ANNOUNCED` y `WD_LEADER_CHANGED`.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd src && go test ./watchdog/ -run 'TestWatchdog' -v`
Expected: FAIL (`Watchdog` no definido)

- [ ] **Step 3: Implement `Watchdog`**

Crear `watchdog.go`: construir componentes en `New`, arrancarlos en `Run` con un `errgroup`-like manual (goroutines + canal de errores, o simplemente lanzar y loguear errores fatales con cancel del ctx raíz). El mapeo evento→log es una función `logElectionEvent(ev ElectionEvent)` y otra `logPeerEvent(ev PeerEvent)`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd src && go test -race ./watchdog/... -v`
Expected: PASS (todos los tests del paquete), sin data races

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/watchdog.go src/watchdog/watchdog_test.go
git commit -m "feat(watchdog): orquestador con logging del vocabulario de eventos"
```

---

### Task 7: Binario `main.go` + build en Dockerfile

**Files:**
- Create: `src/watchdog/main.go`
- Modify: `src/Dockerfile:14-17`

**Interfaces:**
- Consumes: `logging.Init`, `ready.Mark`, `Watchdog`, `LoadConfig`.

- [ ] **Step 1: Implement `main.go`**

Mismo esqueleto que `src/chaos_monkey/main.go`: `run() int` + `main() { os.Exit(run()) }`. Secuencia: `logging.Init("watchdog", id)` (id de `WD_ID` parseado antes que el resto de la config, o mover `logging.Init` después de `LoadConfig` usando `cfg.ID`), `LoadConfig()`, `New(cfg)`, ctx con `signal.NotifyContext(os.Interrupt, syscall.SIGTERM)`, `w.Run(ctx)`. Log de arranque `node started` con socket/puertos/timeouts (estilo chaos_monkey).

- [ ] **Step 2: Add watchdog to the image build**

En `src/Dockerfile`, agregar `./watchdog` a la lista del `go build` (línea 15-17).

- [ ] **Step 3: Verify build + full test suite**

Run: `cd src && go build ./watchdog && go test -race ./watchdog/... && go vet ./watchdog/...`
Expected: compila, tests verdes, vet limpio. Luego `docker compose build` (o `docker build src/`) para confirmar que la imagen construye con el nuevo binario.

- [ ] **Step 4: Commit**

```bash
git add src/watchdog/main.go src/Dockerfile
git commit -m "feat(watchdog): binario main y build en la imagen"
```

---

### Task 8: Servicios en `gen_scenario.py` + verificación de integración

**Files:**
- Modify: `scripts/gen_scenario.py` (DEFAULTS ~línea 29-55, OPTIONAL_QUANTITIES, `build_services` antes del bloque de clients ~línea 386)
- Modify: `.env.example`

**Interfaces:**
- Consumes: Task 7 (imagen con `/app/watchdog`).

- [ ] **Step 1: Add watchdog generation to `gen_scenario.py`**

En `DEFAULTS` agregar:

```python
"WATCHDOG_QUANTITY": 0,
"WD_HEARTBEAT_INTERVAL": "2s",
"WD_HEARTBEAT_TIMEOUT": "1s",
"WD_MISSED_PINGS": "3",
"WD_ELECTION_TIMEOUT": "5s",
"WD_REJOIN_OBSERVER_PERIOD": "10s",
```

Agregar `"WATCHDOG_QUANTITY"` a `OPTIONAL_QUANTITIES`. Cambiar el default de `CHAOS_EXCLUDE` a `"rabbitmq,client,chaos_monkey,watchdog"`. En `build_services`, antes del bloque de clients:

```python
    if cfg["WATCHDOG_QUANTITY"] >= 1:
        n = cfg["WATCHDOG_QUANTITY"]
        peers = ",".join(f"watchdog_{j}" for j in range(1, n + 1))
        for i in range(1, n + 1):
            services[f"watchdog_{i}"] = node("watchdog", [
                f"WD_ID={i}",
                f"WD_PEERS={peers}",
                "WD_CONTROL_PORT=9101",
                f"WD_HEARTBEAT_INTERVAL={cfg['WD_HEARTBEAT_INTERVAL']}",
                f"WD_HEARTBEAT_TIMEOUT={cfg['WD_HEARTBEAT_TIMEOUT']}",
                f"WD_MISSED_PINGS={cfg['WD_MISSED_PINGS']}",
                f"WD_ELECTION_TIMEOUT={cfg['WD_ELECTION_TIMEOUT']}",
                f"WD_REJOIN_OBSERVER_PERIOD={cfg['WD_REJOIN_OBSERVER_PERIOD']}",
                "LOG_LEVEL=info",
            ], ports=None, depends_on_rabbit=False, healthcheck=True)
```

- [ ] **Step 2: Add variables to `.env.example`**

Agregar el bloque:

```
# Watchdogs (M1: eleccion de lider + supervision mutua)
WATCHDOG_QUANTITY=0
WD_HEARTBEAT_INTERVAL=2s
WD_HEARTBEAT_TIMEOUT=1s
WD_MISSED_PINGS=3
WD_ELECTION_TIMEOUT=5s
WD_REJOIN_OBSERVER_PERIOD=10s
```

- [ ] **Step 3: Verify generation**

Run: `printf 'WATCHDOG_QUANTITY=3\n' > /tmp/wd.env && python3 scripts/gen_scenario.py /tmp/wd.env /tmp/wd-compose.yaml && grep -c "watchdog_" /tmp/wd-compose.yaml`
Expected: el compose generado contiene los 3 servicios `watchdog_1/2/3` con `WD_PEERS=watchdog_1,watchdog_2,watchdog_3` y healthcheck. Regenerar también el escenario real (`python3 scripts/gen_scenario.py` con el `.env` vigente) para no dejar `docker-compose.yaml` desactualizado, y commitearlo si cambia.

- [ ] **Step 4: Manual integration demo (spec §5)**

1. `WATCHDOG_QUANTITY=3` en `.env`, `python3 scripts/gen_scenario.py`, `docker compose up -d --build watchdog_1 watchdog_2 watchdog_3`.
2. `docker compose logs watchdog_1 watchdog_2 watchdog_3 | grep -E "WD_(ELECTION|LEADER|COORDINATOR)"` → una elección inicial, un único líder = mayor ID.
3. `docker kill watchdog_3` → `WD_PEER_DOWN` + `WD_ELECTION_STARTED` + nuevo `WD_COORDINATOR_ANNOUNCED` con líder 2 en los logs de los sobrevivientes.
4. `docker start watchdog_3` → `WD_PEER_UP` + `WD_REJOIN_OBSERVER`, **sin** cambio de líder.

- [ ] **Step 5: Commit**

```bash
git add scripts/gen_scenario.py .env.example docker-compose.yaml
git commit -m "feat(watchdog): servicios watchdog en gen_scenario y compose"
```

---

## Cierre del milestone

- [ ] `cd src && go test -race ./...` verde en todo el módulo (no solo `watchdog`).
- [ ] Demo manual de los 4 pasos del spec §5 ejecutada y logs capturados.
- [ ] Marcar los criterios de aceptación del spec M1 como verificados.
