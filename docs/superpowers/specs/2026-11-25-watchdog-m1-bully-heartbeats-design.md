# Watchdog M1 — Elección de líder (bully) y supervisión mutua

**Fecha:** 2026-11-25
**Estado:** pendiente de revisión
**Spec base:** `2026-11-23-watchdog-cluster-design.md` (este milestone lo implementa parcialmente; no lo modifica)

## 1. Contexto

Primer milestone del cluster de watchdogs. El objetivo es tener el esqueleto del binario `watchdog` con **bully funcionando y supervisión mutua por heartbeats UDP**, sin monitoreo de nodos ni acciones correctivas (watchdog "dummy": detecta y anuncia, no actúa). La prioridad es la **observabilidad**: logs estructurados que muestren todo el proceso de elección, para demo y debugging.

## 2. Alcance

**Dentro:**
- Binario `src/watchdog/` con config por env vars (convención `getEnvOrDefault` + `ParseDuration`, mismos defaults del spec base).
- Heartbeats UDP entre los 3 watchdogs (ping/pong de supervisión mutua, mismo formato que tendrá el ping a nodos).
- Elección de líder bully sobre TCP (ELECTION/OK/COORDINATOR), con modo observador al reincorporarse.
- Vocabulario de logs estructurados (slog) del proceso completo.
- Healthcheck `/tmp/ready` tras listeners activos.
- 3 réplicas en compose (`watchdog_1/2/3`) agregadas a `scripts/gen_scenario.py`, **sin** socket de Docker (no actúan todavía).

**Fuera:** ping a nodos de procesamiento, fault reports, kill/start, reparto dinámico (M2–M4).

## 3. Diseño

### 3.1 Configuración (subconjunto M1)

| Variable | Default | Gobierna |
|---|---|---|
| `WD_ID` | requerida | Identidad numérica (1, 2, 3). Ordena el bully. |
| `WD_PEERS` | requerida | CSV `host:puerto` de peers (TCP control + UDP heartbeat). |
| `WD_HEARTBEAT_INTERVAL` | `2s` | Intervalo de heartbeat UDP a peers. |
| `WD_HEARTBEAT_TIMEOUT` | `1s` | Timeout de cada heartbeat. |
| `WD_MISSED_PINGS` | `3` | Pings perdidos consecutivos para sospechar a un peer. |
| `WD_ELECTION_TIMEOUT` | `5s` | Espera de respuestas ELECTION/OK. |
| `WD_REJOIN_OBSERVER_PERIOD` | `10s` | Modo observador al reincorporarse antes de lanzar elección. |
| `WD_CONTROL_PORT` | `9101` | Puerto TCP de control (bully). |
| `WD_HEARTBEAT_PORT` | `9101` | Puerto UDP de heartbeats (puede coincidir con el de control; UDP y TCP son espacios distintos). |
| `LOG_LEVEL` | `info` | Nivel de `slog`. |

### 3.2 Heartbeats mutuos

- Un socket UDP de escucha; un pinger por peer. Mismo patrón del spec base: goroutine por peer, esperas por `select` con `time.Timer` canceleables + `ctx.Done()`.
- Pong de watchdog: `{magic, PONG, seq, sender_id, generation, heartbeat_seq}`. `generation` se incrementa en cada arranque del proceso (necesario para M2; en M1 se loguea).
- Un peer se marca **sospechoso** al primer ping perdido y **caído** tras `WD_MISSED_PINGS` consecutivos. El regreso (pong con generation distinta) se loguea como recuperación.

### 3.3 Bully

- TCP. Mensajes: `ELECTION {from_id}`, `OK {from_id}`, `COORDINATOR {from_id}`.
- Disparo: al arrancar; al detectar coordinador caído por heartbeats; al recibir ELECTION de menor ID (responde OK y lanza la suya).
- Regla de éxito: quien no recibe OK de IDs mayores dentro de `WD_ELECTION_TIMEOUT` se autoproclama y envía COORDINATOR a todos.
- Modo observador al reincorporarse (`WD_REJOIN_OBSERVER_PERIOD`): no lanza elección, solo escucha; si vence sin coordinador, lanza.
- En M1 el líder **no ejecuta acciones**: su único comportamiento especial es loguear el estado global de peers.

### 3.4 Logging (vocabulario de eventos)

Todos los eventos llevan `wd_id` y `ts`. Eventos del milestone:

| Evento | Campos | Cuándo |
|---|---|---|
| `WD_STARTED` | id, peers | arranque |
| `WD_PEER_SUSPECTED` | peer_id, missed | primer heartbeat perdido |
| `WD_PEER_DOWN` | peer_id | umbral de pings perdidos |
| `WD_PEER_UP` | peer_id, generation, prev_generation | pong tras caída |
| `WD_ELECTION_STARTED` | reason (coordinator_down / election_recv / startup), initiator | inicio de elección |
| `WD_ELECTION_OK_SENT` | to_id | responde OK a un menor |
| `WD_ELECTION_OK_RECV` | from_id | recibe OK de un mayor |
| `WD_LEADER_CHANGED` | old_leader, new_leader | cambio de coordinador |
| `WD_COORDINATOR_ANNOUNCED` | leader_id | recibe/emite COORDINATOR |
| `WD_REJOIN_OBSERVER` | period | entra en observador |
| `WD_HEARTBEAT` | (debug) peer_id, seq | cada heartbeat, solo `LOG_LEVEL=debug` |

Los eventos de elección y cambio de líder van a nivel `info`; heartbeats individuales a `debug` para no ensuciar la demo.

## 4. Modelo de concurrencia

El definido en el spec base (sección 7): goroutine por peer, un receiver UDP, una election state machine serializada por channels, `select` con timers canceleables, `-race` en tests. Sin sleeps bloqueantes.

## 5. Testing

- **Unitarios:** codec de mensajes; bully en loopback TCP (elección a 3, líder caído → re-elección, observador anti-flap al reincorporarse); máquina de estados de peer (sospechoso/caído/recuperado).
- **Integración manual:**
  1. Levantar los 3 watchdogs → logs muestran elección inicial y un único `WD_COORDINATOR_ANNOUNCED` con el mayor ID.
  2. `docker kill watchdog_3` (siendo líder) → `WD_PEER_DOWN` en los otros dos, `WD_ELECTION_STARTED`, nuevo líder.
  3. `docker start watchdog_3` → `WD_PEER_UP`, observador, **sin** robo de liderazgo.

## 6. Criterios de aceptación

- Un solo líder en régimen, visible en logs.
- Re-elección completa en < `WD_MISSED_PINGS × WD_HEARTBEAT_INTERVAL + WD_ELECTION_TIMEOUT` tras matar al líder.
- La resurrección de un watchdog no provoca cambio de líder.
- `go test -race ./...` verde.
