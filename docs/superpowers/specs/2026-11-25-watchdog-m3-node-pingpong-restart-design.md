# Watchdog M3 — Ping/pong a nodos y acción correctiva sobre ellos

**Fecha:** 2026-11-25
**Estado:** pendiente de revisión
**Spec base:** `2026-11-23-watchdog-cluster-design.md` · **Depende de:** M1, M2

## 1. Contexto

Tercer milestone: los watchdogs monitorean a los **nodos de procesamiento** (workers, gateways, routers) por ping/pong UDP, detectan caídos (sin pongs) y colgados (pongs sin progreso), y el líder los reinicia. Es el milestone que satisface el requerimiento central del TP: disponibilidad verificada por comunicación directa, sin Docker.

## 2. Alcance

**Dentro:**
- Paquete `src/common/progress/`: contador atómico de mensajes procesados, generation counter, listener UDP de pings.
- Integración en todos los `main.go` (workers, gateways, routers) y en el ack del middleware.
- Partición **fija** de nodos por watchdog (`WD_NODES`, CSV por slice).
- Detección de nodo caído y colgado; fault reports TCP al líder; verificación del líder; kill + start de nodos.
- Compose: servicios de nodos con `WD_PONG_PORT` expuesto en la red interna; `WD_NODES` por watchdog.

**Fuera:** reparto dinámico ante caída de un watchdog (M4).

## 3. Diseño

### 3.1 Lado del nodo (`common/progress`)

- `progress.Start(port)` levanta el listener UDP **antes** de conectar a RabbitMQ (pongs desde el primer segundo).
- `processed_count` (atómico): workers lo incrementan en el ack del middleware (`src/common/middleware/`); gateways/routers por mensaje de cliente procesado.
- `generation`: se incrementa en cada arranque; viaja en el pong.
- Pong: `{magic, PONG, seq, node_id, replica_id, processed_count, generation, timestamp}` (timestamp informativo). Respuesta a la dirección origen del ping.
- Config: `WD_PONG_PORT` (default 9100). Una línea en cada `main.go`, patrón `ready.Mark()`.

### 3.2 Configuración (agrega a M2)

| Variable | Default | Gobierna |
|---|---|---|
| `WD_NODES` | requerida | CSV `host:puerto` de la slice de nodos de este watchdog. |
| `WD_PING_INTERVAL` | `2s` | Intervalo entre pings a nodos. |
| `WD_PING_TIMEOUT` | `1s` | Timeout de cada ping. |
| `WD_NO_PROGRESS_WINDOW` | `30s` | Contador estático + otra slice avanzando → nodo colgado. |
| `WD_ACTION_VERIFY_PINGS` | `3` | Pings de verificación del líder ante un fault report. |

### 3.3 Detección y acción

- **Caído:** `WD_MISSED_PINGS` pings sin respuesta.
- **Colgado:** contador estático por `WD_NO_PROGRESS_WINDOW` **y** otro nodo de la misma slice avanzó en la ventana (evita falsos positivos por fin de dataset o nodo sin trabajo).
- El detector no actúa: manda fault report TCP al líder `{node_id, tipo, generation_observada}`. El líder verifica con `WD_ACTION_VERIFY_PINGS` pings propios; confirma o descarta (falso positivo de congestión).
- **Acción:** kill + start idempotente, gracia post-restart, cooldown, coalescing mientras hay restart en curso, `WD_MAX_RESTART_ATTEMPTS` + `WD_FAIL_BACKOFF`. Todo igual que M2 (mismo executor; los nodos son targets más).
- **Excepción de peers:** el líder revive peers watchdogs por auto-detección sin fault report (M2).
- La recuperación de un nodo tras restart la hace el propio nodo: snapshots en `STATE_DIR` (kill/start preserva el filesystem del contenedor) + re-entrega de mensajes no ack-eados por RabbitMQ.

### 3.4 Logging (agrega a M2)

| Evento | Campos | Cuándo |
|---|---|---|
| `WD_NODE_SUSPECTED` | node_id, missed | primer ping perdido |
| `WD_NODE_DOWN` | node_id | umbral alcanzado |
| `WD_NODE_STALLED` | node_id, window, last_count | colgado detectado |
| `WD_FAULT_REPORT_SENT` | node_id, type, to_leader | detector → líder |
| `WD_FAULT_REPORT_RECV` | node_id, type, from_id | líder recibe |
| `WD_FAULT_DISMISSED` | node_id, reason | verificación descarta |
| `WD_NODE_RESTART_*` | (mismo set que M2) | ciclo de restart del nodo |
| `WD_NODE_UP` | node_id, generation | pong tras restart |

## 4. Testing

- **Unitarios:** `common/progress` (pong con contador y generation; responde al remitente; levanta antes de RabbitMQ); detección caído/colgado con nodos UDP falsos en loopback; verificación del líder (descarta falso positivo, confirma caída real).
- **Integración manual (escenario completo del Makefile):**
  1. Queries en curso + `make chaos-kill TARGET=parser_2` → el nodo vuelve solo; las queries terminan.
  2. Nodo colgado simulado (proceso pausado con `docker pause` o breakpoint) → `WD_NODE_STALLED` → restart.
  3. Fin de dataset: nadie se marca colgado con la slice quieta (regla comparativa).
  4. Matar al líder durante el monitoreo de nodos → re-elección; el nuevo líder sigue actuando por detección (stateless).

## 5. Criterios de aceptación

- Matar cualquier worker/gateway/router con chaos_monkey es transparente para las queries en curso.
- Ningún nodo se declara colgado por fin de dataset o por falta de trabajo.
- La disponibilidad de nodos se decide exclusivamente por pings (revisión de código: ninguna consulta de estado a Docker fuera del executor de kill/start).
- `go test -race ./...` verde.
