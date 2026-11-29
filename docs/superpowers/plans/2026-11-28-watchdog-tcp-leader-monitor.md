# Watchdog TCP + Leader-Only Monitoring Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace watchdog UDP heartbeats with persistent TCP connectivity and elections, and make only the leader monitor all processing nodes concurrently and restart failed targets through a channel-driven executor.

**Architecture:** `PeerMesh` owns persistent full-duplex TCP sessions and connection events; `Election` remains a single-owner state machine over those sessions. A leadership-scoped `NodeMonitor` runs one UDP pinger per node plus one receiver and progress aggregator, while a leadership-scoped `ActionExecutor` serializes all Docker actions from one event channel.

**Tech Stack:** Go 1.27.0, standard library (`net`, `context`, `sync`, `time`, `log/slog`), existing `common/binio`, `common/docker`, Docker Compose and Python/YAML scenario generator. No new dependencies.

**Spec:** `docs/superpowers/specs/2026-11-28-watchdog-tcp-leader-monitor-design.md`

## Global Constraints

- One persistent TCP connection per watchdog pair; the lower ID dials and reconnects, and the same connection carries `HELLO`, `ELECTION`, `OK` and `COORDINATOR`.
- No UDP heartbeats between watchdogs, no fault reports, no node partitions and no `select/default` dropping unique peer/node/executor events.
- Only the current leader runs `NodeMonitor` and starts new Docker actions; every watchdog receives the same complete ordered `WD_NODES` list.
- One persistent pinger goroutine per node, one UDP receiver, and channel-based response dispatch; no waiting for one node blocks another.
- Only `ActionExecutor` calls Docker. Liveness never depends on Docker state; kill + start are idempotent.
- Use channels and owner goroutines for mutable state. No `time.Sleep`; waits use timers, deadlines or `ctx.Done()`.
- Node and watchdog generations change on every process start. Stale connections, pongs and timer events must not affect current state.
- Keep code compact and idiomatic: small config structs, flat fields where practical, no speculative interfaces beyond `ControlSender` and `ContainerController`.
- Preserve unrelated working-tree changes. Commit only files and hunks owned by each completed task; use `git add -p` when a file already contains unrelated local edits.
- Every task runs its focused RED test before implementation, focused GREEN tests afterward, and finishes with `cd src && go test -race -count=1 ./...` before committing.

## Review Focus

- **A stale TCP session closes after reconnection:** its error must not mark the replacement session down. Task 2 pins this with `TestMeshStaleCloseDoesNotDownCurrentSession`.
- **A leadership term ends with UDP traffic or actions in flight:** old pongs and pending events must not reach the next term, while an already successful kill gets its matching start. Tasks 6 and 8 pin this.
- **One node is silent while peers answer out of order:** the silent node must time out without delaying healthy nodes. Task 7 pins this with real loopback UDP.
- **A grace/backoff timer from an older restart fires late:** `CycleID` mismatch must make it a no-op. Task 6 pins this.
- **Docker reports kill of a stopped target or start of a running target:** the executor treats the configured client success semantics as idempotent and does not use those responses as liveness evidence. Task 6 pins this with fake controller responses.

---

### Task 1: Node and HELLO Wire Codecs

**Files:**
- Modify: `src/common/binio/binio.go`
- Create: `src/common/binio/binio_test.go`
- Modify: `src/watchdog/protocol/protocol.go`
- Modify: `src/watchdog/protocol/protocol_test.go`

**Interfaces:**
- Consumes: existing `binio.Reader`, `binio.Writer`, `Type`, `Control` and frame functions.
- Produces:
  - `func (r *binio.Reader) Remaining() int`
  - `const HelloType Type`, `MaxDatagramSize = 4096`, `MaxNodeID = 255`
  - `Hello{FromID uint32, Generation uint64}`, `NodePing{Seq uint64}`
  - `NodePong{Seq uint64, NodeID string, ProcessedCount uint64, Generation uint64, Timestamp int64}`
  - `EncodeHello`/`DecodeHello`, `EncodeNodePing`/`DecodeNodePing`, `EncodeNodePong`/`DecodeNodePong`
- Existing watchdog `Ping`/`Pong` remain temporarily so the current heartbeat code still compiles. `HelloType` is appended after existing type values; `DecodeControl` still accepts only election controls.

- [ ] **Step 1: Write failing codec tests**

Add round trips with exact values and rejection cases:

```go
func TestNodePongRoundTrip(t *testing.T) {
	want := NodePong{Seq: 42, NodeID: "parser_1", ProcessedCount: 99, Generation: 3, Timestamp: 1234}
	got, err := DecodeNodePong(EncodeNodePong(want))
	if err != nil || got != want { t.Fatalf("got %+v, %v; want %+v", got, err, want) }
}

func TestNodePongRejectsTrailingBytes(t *testing.T) {
	data := append(EncodeNodePong(NodePong{NodeID: "parser_1"}), 0)
	if _, err := DecodeNodePong(data); err == nil { t.Fatal("accepted trailing byte") }
}
```

Also add `TestHelloRoundTrip`, `TestNodePingRoundTrip`, `TestNodePongRejectsNodeIDOver255Bytes`, and trailing-byte cases for existing `Ping`, `Pong` and `Control`. Test `Remaining` at zero, partially consumed and fully consumed input.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./watchdog/protocol ./common/binio`
Expected: compile failure for missing node/HELLO symbols and `Remaining`.

- [ ] **Step 3: Implement the codecs**

Use big endian and `WriteString`/`ReadString` for `NodeID`. Validate `1 <= len(NodeID) <= MaxNodeID` on node pongs. Check `Remaining() == 0` after every protocol decode. Use `MaxDatagramSize` only for UDP buffers; leave `MaxFrameSize = 64` for TCP.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test ./watchdog/protocol ./common/binio && go test -race -count=1 ./...`
Expected: all packages pass.

- [ ] **Step 5: Commit**

```bash
git add src/common/binio src/watchdog/protocol
git commit -m "feat(watchdog): add node and TCP hello codecs"
```

### Task 2: Persistent TCP PeerMesh

**Files:**
- Create: `src/watchdog/watchdog/mesh.go`
- Create: `src/watchdog/watchdog/mesh_test.go`

**Interfaces:**
- Consumes: protocol `Hello`, `Control`, `ReadFrame` and `WriteFrame` from Task 1.
- Produces:
  - `type MeshConfig struct { ReconnectInterval, KeepAlive, HandshakeTimeout time.Duration }`
  - `type ConnectivityEventKind byte` with `ConnectivityDown`, `ConnectivityUp`
  - `type ConnectivityEvent struct { Kind ConnectivityEventKind; PeerID int; Generation, PrevGeneration uint64 }`
  - `func NewPeerMesh(id int, generation uint64, peers map[int]string, listener net.Listener, cfg MeshConfig, logger *slog.Logger) *PeerMesh`
  - `func (m *PeerMesh) Run(ctx context.Context) error`
  - `func (m *PeerMesh) Controls() <-chan protocol.Control`
  - `func (m *PeerMesh) Events() <-chan ConnectivityEvent`
  - `func (m *PeerMesh) Send(ctx context.Context, peerID int, msg protocol.Control) bool`
- `Send` returns false while disconnected. A full/broken writer queue closes that session and emits disconnection rather than silently dropping a queued control.

- [ ] **Step 1: Write failing mesh tests**

Use three real loopback listeners and wait on channels, not sleeps:

```go
func TestMeshUsesOneConnectionForBothDirections(t *testing.T) {
	// Start IDs 1 and 2; wait for both PeerUp events.
	// Send ELECTION 1→2 and OK 2→1.
	// Assert both Controls channels receive the exact messages.
}

func TestMeshStaleCloseDoesNotDownCurrentSession(t *testing.T) {
	// Replace generation-1 session with generation 2, then close/read-error the old session.
	// Assert no PeerDown for the current generation and the replacement still exchanges Control.
}
```

Add `TestMeshDisconnectAndReconnect`, `TestMeshRejectsWrongDirectionHello`, `TestMeshRejectsUnknownPeer`, and cancellation/channel-close assertions. Reuse real ports on restart using the existing test socket helpers where possible.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./watchdog/watchdog -run 'TestMesh' -count=1`
Expected: compile failure because `PeerMesh` and `MeshConfig` do not exist.

- [ ] **Step 3: Implement PeerMesh**

Perform bilateral HELLO with `HandshakeTimeout`, enable keepalive, and validate known ID plus lower-ID-dials-higher-ID direction. Give each active peer one writer channel/goroutine and one reader goroutine. Track session identity so only the current session emits events. Lower IDs retry with a ticker; all sends to public channels select on `ctx.Done()`.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test -race ./watchdog/watchdog -run 'TestMesh' -count=1 && go test -race -count=1 ./...`
Expected: mesh scenarios and all existing packages pass.

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/watchdog/mesh.go src/watchdog/watchdog/mesh_test.go
git commit -m "feat(watchdog): add persistent TCP peer mesh"
```

### Task 3: Run Bully Over PeerMesh and Remove UDP Peer Heartbeats

**Files:**
- Modify: `src/watchdog/watchdog/election.go`
- Modify: `src/watchdog/watchdog/election_test.go`
- Modify: `src/watchdog/watchdog/watchdog.go`
- Modify: `src/watchdog/watchdog/watchdog_test.go`
- Delete: `src/watchdog/watchdog/heartbeat.go`, `heartbeat_test.go`, `peer.go`, `peer_test.go`

**Interfaces:**
- Consumes: `PeerMesh`, `ConnectivityEvent` and `MeshConfig` from Task 2.
- Produces:
  - `type ControlSender interface { Send(context.Context, int, protocol.Control) bool }`
  - `func NewElection(id int, peers map[int]string, sender ControlSender, cfg ElectionConfig, logger *slog.Logger) *Election`
  - `func (e *Election) Run(ctx context.Context, controls <-chan protocol.Control) error`
  - `func (e *Election) NotifyPeerEvent(ctx context.Context, event ConnectivityEvent) bool`
  - `func (w *Watchdog) run(ctx context.Context, control net.Listener) error`
- `Leader`, `LeaderChanges` and the existing election phase model remain. `NotifyPeerEvent` uses a cancellable send, never `default`.

- [ ] **Step 1: Adapt election tests to the desired API**

Use a fake `ControlSender` plus input channels for state-machine tests and real `PeerMesh` for integration. Preserve assertions for highest ID, coordinator loss, simultaneous elections, stale controls, rejoin observer and cancellation. Replace heartbeat loss with:

```go
event := ConnectivityEvent{Kind: ConnectivityDown, PeerID: 3, Generation: oldGeneration}
if !election.NotifyPeerEvent(ctx, event) { t.Fatal("peer event not delivered") }
```

Add `TestElectionPeerUpClearsFencing` and assert a recovered peer can announce/coordinate again. Remove all UDP heartbeat tests and `Missed`/`PeerSuspected` assertions.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./watchdog/watchdog -run 'TestThreeNodes|TestCoordinator|TestRejoin' -count=1`
Expected: compile failure against the old election and `run` signatures.

- [ ] **Step 3: Integrate mesh and election**

Delete UDP heartbeat ownership from `Watchdog`; it opens only the TCP listener and runs mesh + election. Move the shared `eventAttr` constant to `watchdog.go` before deleting `heartbeat.go`. Forward every mesh connectivity event to election and retain peer state for logs. Replace network sends with `ControlSender.Send` using the election context. Make leader-change delivery cancellable and lossless. Remove `PeerState` and obsolete heartbeat configuration usage from production code without changing unrelated config defaults yet.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test -race ./watchdog/... -count=1 && go test -race -count=1 ./...`
Expected: TCP election, failover, rejoin and all existing packages pass; no watchdog UDP heartbeat code remains.

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/watchdog/{election.go,election_test.go,watchdog.go,watchdog_test.go,mesh.go,mesh_test.go,heartbeat.go,heartbeat_test.go,peer.go,peer_test.go}
git commit -m "refactor(watchdog): run bully over persistent TCP"
```

### Task 4: UDP Progress Server for Processing Nodes

**Files:**
- Create: `src/common/progress/progress.go`
- Create: `src/common/progress/progress_test.go`

**Interfaces:**
- Consumes: `NodePing`, `NodePong`, codecs and limits from Task 1.
- Produces:
  - `type Server struct` with `Close() error`
  - `func Start(nodeID string, port int) (*Server, error)`
  - `func StartFromEnv() (*Server, error)` reading required `WD_NODE_ID` and `WD_PONG_PORT=9100`
  - `func Increment()` and `func Processed() uint64`
- The package-level processed counter is atomic. Server generation is `uint64(time.Now().UnixNano())`; pong timestamp is informational wall-clock nanoseconds.

- [ ] **Step 1: Write failing progress tests**

```go
func TestServerRepliesWithIdentityAndProgress(t *testing.T) {
	server, err := Start("parser_1", 0)
	if err != nil { t.Fatal(err) }
	defer server.Close()
	Increment()
	pong := exchangePing(t, server)
	if pong.NodeID != "parser_1" || pong.ProcessedCount != 1 || pong.Generation == 0 {
		t.Fatalf("unexpected pong: %+v", pong)
	}
}
```

Add tests for response to the ping source address, monotonically increasing processed count, malformed datagrams not stopping the receiver, missing `WD_NODE_ID`, invalid port and idempotent close. Isolate global counter state between tests without adding production reset hooks.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./common/progress -count=1`
Expected: package or exported symbols missing.

- [ ] **Step 3: Implement the progress server**

Bind UDP before returning, expose the actual bound address through an unexported field accessible to same-package tests, and run one receiver loop. Reply only to valid node pings and report startup failures. `Close` unblocks the receiver and waits for it.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test -race ./common/progress -count=1 && go test -race -count=1 ./...`
Expected: all tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/common/progress
git commit -m "feat(progress): add UDP node liveness server"
```

### Task 5: Instrument Node Startup and Processed Work

**Files:**
- Modify the `main.go` of every monitored role: `gateway`, `router`, `parser`, `tokenizer`, `images_downloader`, `results_q1`, `results_q2`, `split_words`, `words_shared`, `sum_q4`, `top20_reducer`, `top20_joiner`, `count_words`, `sum_q5`, `avg_joiner`, `filter_q5`, `results_q5` under `src/`.
- Modify: `src/common/middleware/factory.go` and its existing tests.
- Modify: `src/gateway/ingestion.go`, `src/gateway/session_test.go` or the relevant existing ingestion test file.
- Modify: `src/router/main.go`, `src/router/balancer_test.go` or the relevant existing router test file.

**Interfaces:**
- Consumes: `progress.StartFromEnv`, `Increment`, `Processed` and `Server.Close` from Task 4.
- Produces: every monitored process starts its UDP listener before RabbitMQ/client serving and increments progress only after successful processing/ack.

- [ ] **Step 1: Write failing instrumentation tests**

Add focused tests with before/after assertions:

```go
before := progress.Processed()
invokeSuccessfulAckOrProcessedMessage(t)
if progress.Processed() != before+1 { t.Fatal("successful work did not increment progress") }
```

Cover middleware ack success, gateway article batch and EOF after client ACK, and router response after successful gateway assignment. Add failure-path assertions showing failed publish/client write does not increment. Adapt startup tests to provide `WD_NODE_ID` and an available `WD_PONG_PORT`.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./common/middleware ./gateway ./router -count=1`
Expected: new progress assertions fail before instrumentation.

- [ ] **Step 3: Instrument all monitored processes**

Start and defer close of `progress.Server` before RabbitMQ initialization in workers/gateway and before serving clients in router. In `consumeLoop`, increment only when `msgD.Ack(false)` returns nil. Increment gateway progress after successful article-batch and EOF acknowledgements, and router progress after a successful assignment response. Do not instrument client, chaos monkey or watchdog as processing nodes.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test -race ./common/middleware ./gateway ./router -count=1 && go test -race -count=1 ./...`
Expected: all success/failure counter assertions and the complete suite pass.

- [ ] **Step 5: Commit**

```bash
git add src/common/middleware src/common/progress src/gateway src/router
git add src/{parser,tokenizer,images_downloader,results_q1,results_q2,split_words,words_shared,sum_q4,top20_reducer,top20_joiner,count_words,sum_q5,avg_joiner,filter_q5,results_q5}/main.go
git commit -m "feat(progress): instrument monitored node work"
```

### Task 6: Channel-Driven ActionExecutor

**Files:**
- Create: `src/watchdog/watchdog/executor.go`
- Create: `src/watchdog/watchdog/executor_test.go`

**Interfaces:**
- Produces:
  - `type TargetKind byte` with `TargetNode`, `TargetWatchdog`
  - `type ExecutorEventKind byte` with `RestartRequested`, `RecoveryObserved`, `GraceExpired`, `BackoffExpired`
  - `type ExecutorEvent struct { Kind ExecutorEventKind; TargetID string; TargetKind TargetKind; Reason string; Generation, CycleID uint64 }`
  - `type ExecutorConfig struct { StartGrace, RestartCooldown, FailBackoff time.Duration; MaxRestartAttempts int }`
  - `type ContainerController interface { KillContainer(context.Context, string, string) error; StartContainer(context.Context, string) error }`
  - `func NewActionExecutor(cfg ExecutorConfig, containers ContainerController, events chan ExecutorEvent, logger *slog.Logger) *ActionExecutor`
  - `func (e *ActionExecutor) Run(ctx context.Context) error`
- Docker restart signal is `SIGKILL`; no container listing or state query is added.

- [ ] **Step 1: Write failing executor tests**

Use a thread-safe fake controller and event channel:

```go
func TestExecutorRestartsAndConfirmsNewGeneration(t *testing.T) {
	// Send RestartRequested{TargetID:"parser_1", Generation:1}.
	// Assert KillContainer("parser_1", SIGKILL) then StartContainer("parser_1").
	// Send RecoveryObserved with Generation 2 and assert attempts/restarting are cleared.
}
```

Add tests for recovery-before-restart skipping stale work, coalescing during grace/cooldown, grace expiry retry, max attempts/backoff/recovery of eligibility, stale `CycleID` no-op, stopped/already-running idempotent controller responses, and kill/start completion after cancellation. For the cancellation case, cancel after successful kill and assert start is still attempted with a bounded non-canceled completion context.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./watchdog/watchdog -run 'TestExecutor' -count=1`
Expected: compile failure for missing executor types.

- [ ] **Step 3: Implement the executor**

Keep per-target state in the Run goroutine. Send timer expirations back through `events` with the current `CycleID`; ignore mismatches. Use cancellable timer sends and no dropped events. Once kill succeeds, invoke start with `context.WithoutCancel(ctx)` so the real Docker client's existing 10-second HTTP timeout bounds completion; start no new action after cancellation.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test -race ./watchdog/watchdog -run 'TestExecutor' -count=1 && go test -race -count=1 ./...`
Expected: all executor order, retry, stale-timer and cancellation tests pass.

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/watchdog/executor.go src/watchdog/watchdog/executor_test.go
git commit -m "feat(watchdog): add channel-driven restart executor"
```

### Task 7: Concurrent Leader NodeMonitor and Progress Aggregation

**Files:**
- Create: `src/watchdog/watchdog/monitor.go`
- Create: `src/watchdog/watchdog/monitor_test.go`
- Create: `src/watchdog/watchdog/progress.go`
- Create: `src/watchdog/watchdog/progress_test.go`

**Interfaces:**
- Consumes: node codecs from Task 1 and `ExecutorEvent` from Task 6.
- Produces:
  - `type NodeTarget struct { ID, Role, Addr string }`
  - `type MonitorConfig struct { Nodes []NodeTarget; Interval, Timeout, NoProgressWindow time.Duration; MissedPings int }`
  - `func NewNodeMonitor(cfg MonitorConfig, events chan<- ExecutorEvent, logger *slog.Logger) *NodeMonitor`
  - `func (m *NodeMonitor) Run(ctx context.Context) error`
  - `type ProgressSample struct { NodeID, Role string; Count, Generation uint64 }`
- `Run` binds UDP port 0 and closes the socket on exit. Node IDs remain stable container names.

- [ ] **Step 1: Write failing concurrency and detection tests**

```go
func TestMonitorSilentNodeDoesNotDelayHealthyNode(t *testing.T) {
	// Configure silent_1 and healthy_1 with 20ms interval, 10ms timeout, threshold 2.
	// Healthy node answers every ping; silent node never answers.
	// Assert repeated healthy pongs and silent_1 RestartRequested without a healthy restart.
}
```

Add tests for out-of-order pongs, unknown/stale seq, wrong node ID, DNS failure counted as miss, down emitted once, recovery with old/new generation and cancellation cleaning pending waits. In `progress_test.go`, pin same-role advance required, all-role-quiet no-op, singleton no-op, generation baseline reset and samples outside the window not counting as current progress.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./watchdog/watchdog -run 'TestMonitor|TestProgress' -count=1`
Expected: compile failure for monitor and progress types.

- [ ] **Step 3: Implement monitor and progress tracker**

Run one receiver and one persistent pinger per target. Dispatch pongs by seq through a pending map and validate target identity in the owning pinger. Send valid samples to the monitor loop; the loop owns per-node/per-role monotonic timestamps and emits `RestartRequested{Reason:"stalled"}` only under the comparative rule. Pingers emit suspected/down/up logs and cancellable executor events.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test -race ./watchdog/watchdog -run 'TestMonitor|TestProgress' -count=1 && go test -race -count=1 ./...`
Expected: concurrency, detection and recovery tests pass with no goroutine leaks or races.

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/watchdog/monitor.go src/watchdog/watchdog/monitor_test.go src/watchdog/watchdog/progress.go src/watchdog/watchdog/progress_test.go
git commit -m "feat(watchdog): monitor all nodes concurrently"
```

### Task 8: Configuration and Leadership-Scoped Orchestration

**Files:**
- Modify: `src/watchdog/watchdog/config.go`
- Modify: `src/watchdog/watchdog/watchdog.go`
- Modify: `src/watchdog/watchdog/watchdog_test.go`
- Modify: `src/watchdog/config.go`, `config_test.go`, `main.go`

**Interfaces:**
- Consumes: all component APIs from Tasks 2, 3, 6 and 7.
- Produces:
  - `Config{ID int, Peers map[int]string, Mesh MeshConfig, Election ElectionConfig, Monitor MonitorConfig, Executor ExecutorConfig, ControlPort int, DockerSocket string}`
  - `func New(cfg Config, generation uint64, logger *slog.Logger, containers ContainerController) *Watchdog`
  - Environment defaults from spec: reconnect `1s`, keepalive `5s`, election `5s`, observer `10s`, ping `2s`/`1s`, missed `3`, no-progress `30s`, grace `20s`, cooldown `60s`, attempts `5`, backoff `10m`, control `9101`, Docker socket `/var/run/docker.sock`.
- `main` constructs `docker.NewClient(cfg.DockerSocket)` and passes it to `watchdog.New`.

- [ ] **Step 1: Write failing config and leadership tests**

Add table tests for every new default and invalid zero/negative values, full-node CSV parsing, duplicate node IDs, invalid ports and removed heartbeat variables having no effect. Derive `Role` by removing the final `_<digits>` suffix and preserve input node order.

Add orchestration tests:

```go
func TestOnlyLeaderMonitorsAndFailoverHandsOff(t *testing.T) {
	// Start two watchdogs and fake UDP nodes with a fake ContainerController.
	// Assert exactly one UDP source pings.
	// Stop the leader; assert its pings stop and the successor pings every configured node.
}
```

Add `TestLeaderRestartsAlreadyDownPeerOnAssumption`, `TestFollowerDoesNotRestartNodesOrPeers`, and `TestOldMonitorPongCannotReachNewTerm`. Use real TCP/UDP loopback and recording fakes; avoid inspecting implementation-specific goroutine counts.

- [ ] **Step 2: Run tests to verify RED**

Run: `cd src && go test ./watchdog/... -run 'TestLoadConfig|TestOnlyLeader|TestLeaderRestarts|TestFollower|TestOldMonitor' -count=1`
Expected: compile/config failures for missing fields and leadership wiring.

- [ ] **Step 3: Implement config and orchestration**

Parse `WD_NODES` as ordered `container:port`; use host as ID/container and derive role. Use the same inclusive port range `1..65535` for peer, node and listener validation, with matching error text. Remove `HeartbeatConfig` and all heartbeat env parsing. Give each self-leadership term its own context, executor channel, monitor and executor; cancel and join the old term before another starts. Forward peer events to election and, only while leader, to the executor as watchdog restart/recovery events. On assumption, enqueue currently down peers. Fatal monitor/mesh/election/executor errors cancel the whole watchdog; clean cancellation returns nil and removes readiness.

- [ ] **Step 4: Run focused and full tests**

Run: `cd src && go test -race ./watchdog/... -count=1 && go test -race -count=1 ./...`
Expected: config, leader-only monitoring, handoff, peer recovery and complete suite pass.

- [ ] **Step 5: Commit**

```bash
git add src/watchdog/main.go src/watchdog/config.go src/watchdog/config_test.go src/watchdog/watchdog/config.go src/watchdog/watchdog/watchdog.go src/watchdog/watchdog/watchdog_test.go
git commit -m "feat(watchdog): scope monitoring and actions to leadership"
```

### Task 9: Compose and Scenario Integration

**Files:**
- Modify: `scripts/gen_scenario.py`
- Modify: `.env.example`
- Regenerate: `docker-compose.yaml`, `scenarios/1.yaml`, `scenarios/2.yaml`, `scenarios/3.yaml`, `scenarios/4.yaml`, `scenarios/5.yaml`
- If absent, add focused generator tests using the project's existing Python test convention; do not create a new test framework.

**Interfaces:**
- Consumes: env contract from Task 8 and `WD_NODE_ID`/`WD_PONG_PORT` from Task 4.
- Produces: three fixed watchdogs with identical complete `WD_NODES`, stable target container names, and Docker socket mounted only on watchdogs.

- [ ] **Step 1: Write failing generator checks**

Exercise `build_services` with two parsers and one gateway. Assert:

```python
assert services["parser_1"]["container_name"] == "parser_1"
assert "WD_NODE_ID=parser_1" in services["parser_1"]["environment"]
assert "WD_PONG_PORT=9100" in services["parser_1"]["environment"]
assert "WD_NODES=gateway_1:9100,parser_1:9100,parser_2:9100,router:9100" in watchdog_env
assert "/var/run/docker.sock:/var/run/docker.sock" in services["watchdog_1"]["volumes"]
assert "volumes" not in services["parser_1"]
```

Assert every watchdog has the identical ordered full list, removed heartbeat variables are absent, new timing variables match defaults, and rabbitmq/client/chaos are not monitored. Preserve all configured replica counts.

- [ ] **Step 2: Run generator checks to verify RED**

Run the focused Python check or, if no Python tests exist, run a small `python3` assertion script against `build_services` without writing a scaffolding file.
Expected: assertions fail on missing node identity, full list, stable names or socket mounts.

- [ ] **Step 3: Implement and regenerate**

Build the lexicographically sorted monitored target list after workers exist and before adding watchdogs; exclude rabbitmq and client explicitly. Set `container_name`, node env and watchdog env/volumes. Update `.env.example`, remove obsolete heartbeat settings and regenerate all checked-in Compose files with the existing generator command, preserving scenario quantities.

- [ ] **Step 4: Validate generated YAML and full Go suite**

Run: `python3 scripts/gen_scenario.py` and `docker compose config --quiet`, followed by `cd src && go test -race -count=1 ./...`.
Expected: generator succeeds, Compose validates, all quantities remain unchanged and Go tests pass.

- [ ] **Step 5: Commit**

```bash
git add scripts/gen_scenario.py .env.example docker-compose.yaml scenarios
git commit -m "feat(compose): configure leader-only watchdog monitoring"
```

### Task 10: End-to-End Resilience Verification

**Files:**
- Modify only files required to fix a defect reproduced by this task; each fix follows its own RED→GREEN test cycle.
- No new report or documentation files.

**Interfaces:**
- Consumes: the complete implementation from Tasks 1–9.
- Produces: verified TCP failover, leader-only UDP monitoring and Docker recovery on the generated Compose topology.

- [ ] **Step 1: Run static and full-suite verification**

Run:

```bash
cd src
gofmt -d watchdog common/progress common/binio
go vet ./...
go build ./...
go test -race -count=1 ./...
```

Expected: no formatter diff, vet/build errors or test failures.

- [ ] **Step 2: Build and start the real topology**

Run: `docker build -t tp-wikimedia src && docker compose up -d --build`.
Expected: all services become ready; logs elect one leader and show exactly one active node monitor.

- [ ] **Step 3: Exercise worker and watchdog failures**

1. Kill `parser_1`; verify UDP missed/down, one executor restart, new generation and continued queries.
2. Kill a non-leader watchdog; verify TCP `PeerDown`, no election caused solely by that loss, and leader kill + start of `watchdog_<id>`.
3. Kill the leader; verify TCP detection, Bully convergence, old monitor silence, successor monitoring all nodes and restart of the old leader.
4. Rejoin the higher-ID watchdog; verify observer behavior, one leader and one active monitor per leader process.
5. Simulate stalled progress if the scenario provides a controlled pause; verify same-role comparative detection and no stalled event when the whole role is quiet.

- [ ] **Step 4: Check invariants and clean up**

Inspect logs for duplicate concurrent leaders in regime, follower Docker actions, dropped unique events, panics and stale timer actions. Run `docker compose ps` to confirm recovered containers, then `docker compose down -v --remove-orphans` and `docker compose ps` to confirm the test topology is gone. Run `git status --short`; remove only artifacts created by this verification and leave pre-existing changes untouched.

- [ ] **Step 5: Commit any verified fixes**

If no code changed, do not create an empty commit. Otherwise add only reproduced fixes and their tests, then commit with a message naming the corrected failover or monitoring defect.
