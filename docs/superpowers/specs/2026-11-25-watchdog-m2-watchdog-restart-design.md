# Watchdog M2 — Levantar watchdogs caídos

**Fecha:** 2026-11-25
**Estado:** pendiente de revisión
**Spec base:** `2026-11-23-watchdog-cluster-design.md` · **Depende de:** M1

## 1. Contexto

Segundo milestone: el líder pasa de observar a **actuar**, pero solo sobre sus pares. Cuando un watchdog cae (detectado por heartbeats, nunca por Docker), el líder lo revive con kill + start vía socket de Docker. Incluye re-elección cuando el caído es el propio líder.

## 2. Alcance

**Dentro:**
- Cliente Docker: se reutiliza `src/common/docker/client.go` (`KillContainer`, `StartContainer` ya implementados).
- Volumen `/var/run/docker.sock:/var/run/docker.sock` montado **solo en los watchdogs** (en compose y `gen_scenario.py`).
- Acción del líder: kill + start de peers caídos o colgados, con gracia post-restart y cooldown.
- Logs del ciclo de vida de la acción.

**Fuera:** ping/pong a nodos de procesamiento (M3), reparto dinámico de slices (M4).

## 3. Diseño

### 3.1 Configuración (agrega a M1)

| Variable | Default | Gobierna |
|---|---|---|
| `WD_DOCKER_SOCKET` | `/var/run/docker.sock` | Socket del daemon para kill/start. |
| `WD_START_GRACE` | `20s` | Gracia post-restart antes de re-evaluar al peer (boot del proceso). |
| `WD_RESTART_COOLDOWN` | `60s` | Tiempo mínimo entre restarts del mismo peer. |
| `WD_MAX_RESTART_ATTEMPTS` | `5` | Reintentos consecutivos antes de marcar el peer fallido (solo log). |
| `WD_FAIL_BACKOFF` | `10m` | Cuándo un peer fallido vuelve a ser elegible. |

### 3.2 Flujo de acción

1. El líder detecta con sus propios heartbeats que un peer está caído (`WD_PEER_DOWN`). No se consulta Docker para decidir: la única evidencia es la falta de pongs.
2. El action executor (única goroutine que toca contenedores) ejecuta `KillContainer` (no-op si ya está parado) + `StartContainer`. Las acciones son idempotentes.
3. Entra en gracia (`WD_START_GRACE`): no re-evalúa al peer; los heartbeats de los demás watchdogs siguen su curso.
4. **Confirmación:** el peer responde pong con `generation` distinta a la observada antes del kill → restart exitoso. Si vence la gracia sin pong → intento fallido (suma al contador).
5. Cooldown (`WD_RESTART_COOLDOWN`) entre restarts del mismo peer. Al llegar a `WD_MAX_RESTART_ATTEMPTS`: peer marcado fallido, se loguea, no se reintenta hasta `WD_FAIL_BACKOFF` o reinicio del líder.
6. Todo este estado es **en memoria del líder** (stateless): si el líder cambia, los contadores se resetean y la detección continua re-dispara lo pendiente.

### 3.3 Caída del líder

- Los peers detectan al coordinador caído por heartbeats y re-eligen (M1). El nuevo líder revive al viejo con el mismo flujo 3.2.
- Un watchdog que regresa de un restart entra en modo observador (M1): no lanza elección durante `WD_REJOIN_OBSERVER_PERIOD`.

### 3.4 Logging (agrega a M1)

| Evento | Campos | Cuándo |
|---|---|---|
| `WD_RESTART_INTENT` | target_id, reason (down / stalled) | antes del kill |
| `WD_RESTART_EXECUTED` | target_id, signal | tras kill + start |
| `WD_RESTART_CONFIRMED` | target_id, new_generation | pong con generation nueva |
| `WD_RESTART_GRACE_EXPIRED` | target_id | gracia vencida sin pong |
| `WD_PEER_MARKED_FAILED` | target_id, attempts | agotados reintentos |
| `WD_PEER_ELIGIBLE_AGAIN` | target_id | expiró `WD_FAIL_BACKOFF` |

## 4. Testing

- **Unitarios:** executor con cliente Docker mockeado (interfaz de 2 métodos): kill no-op + start, gracia, cooldown, contador de intentos, marcado de fallido.
- **Integración manual:**
  1. `docker kill watchdog_1` (no líder) → el líder lo revive; logs muestran el ciclo completo INTENT → EXECUTED → CONFIRMED.
  2. `docker kill` al líder → re-elección (M1) y el nuevo líder revive al viejo.
  3. Mata y levanta un watchdog 6 veces seguidas (o baja `WD_MAX_RESTART_ATTEMPTS`) → marcado fallido y backoff.

## 5. Criterios de aceptación

- Ningún watchdog queda caído permanentemente por una falla transitoria: vuelve sin intervención manual.
- Solo el líder ejecuta restarts (verificable en logs: un único `WD_RESTART_INTENT` por caída).
- El proceso de revive nunca consulta estado de Docker para decidir (revisión de código + logs).
- `go test -race ./...` verde.
