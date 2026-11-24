# Cluster de Watchdogs — Diseño

**Fecha:** 2026-11-23
**Estado:** pendiente de revisión
**Alcance:** nuevo subsistema de monitoreo, elección de líder y recuperación de fallas para el TP Wikimedia.

## 1. Contexto y requerimientos

Requerimientos del enunciado que este diseño satisface:

1. Tolerancia a fallas abruptas dentro de un proceso y a caídas repentinas de nodos.
2. Reinicio de procesos caídos ("pudiendo emplear Docker-in-Docker" — permiso, no obligación; se usa montaje del socket de Docker, patrón ya existente en el repo).
3. La disponibilidad de un nodo se verifica **comunicándose con él**; está prohibido usar Docker directa o indirectamente para ello. Docker se usa exclusivamente para matar/levantar contenedores.
4. Uso de un algoritmo de consenso: **Bully** (elección de líder por ID ordenado).
5. Herramienta tipo Chaos-Monkey: el `chaos_monkey` existente (`src/chaos_monkey/`) la cubre; convive con el cluster (uno rompe, el otro repara).

Estado actual relevante del repo:

- Imagen única `tp-wikimedia` con un binario por rol (`gateway`, `router`, `parser`, …).
- Cliente Docker sobre unix socket en `src/common/docker/client.go` con `KillContainer` y `StartContainer` ya implementados (usado hoy por `chaos_monkey`).
- Healthchecks por archivo `/tmp/ready` (`common/ready`), configuración por env vars con `getEnvOrDefault`, logging con `slog` (`common/logging`), snapshots atómicos en `STATE_DIR` (`common/state`).
- `scripts/gen_scenario.py` genera los `scenarios/*.yaml` a partir de los cuales se materializa `docker-compose.yaml`.
- Los nodos persisten estado en `STATE_DIR=/var/lib/tp-state` (filesystem del contenedor: sobrevive a `kill`/`start`, no a `rm`).

## 2. Objetivos y criterios de éxito

- Todo proceso del sistema (workers, gateways, routers) es monitoreado por comunicación directa (ping/pong UDP); ninguna decisión de liveness usa Docker.
- Un único líder elegido por Bully ejecuta todas las acciones correctivas (kill + start de contenedores vía socket de Docker).
- Ante la caída del líder, se re-elige y el nuevo líder recupera las acciones inconclusas mediante un WAL + período de gracia, sin ejecutar restarts duplicados ni perderse restarts pendientes.
- Los umbrales y tiempos de espera son configurables por env vars (convención `WD_*`, misma técnica de parseo que `chaos_monkey`).
- Demo de resiliencia: `chaos_monkey` mata contenedores; el cluster los revive sin intervención manual y sin pérdida de resultados de las queries en curso (los nodos recuperan estado desde `STATE_DIR` y los mensajes persisten en RabbitMQ).

## 3. Arquitectura general

Binario nuevo `watchdog` (`src/watchdog/`) en la misma imagen. Tres réplicas con **partición fija de nodos** (env var), más supervisión mutua entre watchdogs:

| Watchdog | ID | Nodos monitoreados (slice) |
|---|---|---|
| `watchdog_1` | 1 | gateways (3), routers (3) |
| `watchdog_2` | 2 | parser ×3, tokenizer ×3, images_downloader ×3, results_q1 ×3, results_q2 ×3, split_words ×3, words_shared ×2 |
| `watchdog_3` | 3 | sum_q4 ×3, top20_reducer ×2, top20_joiner ×3, count_words ×3, sum_q5 ×3, avg_joiner ×3, filter_q5 ×3, results_q5 ×3 |

- Cada watchdog además pinea a sus **dos peers** (mismo protocolo UDP). Supervisión mutua completa con solo 2 pings extra por watchdog.
- Excluidos del monitoreo: `rabbitmq` (broker), `client` (usuario del sistema), `chaos_monkey` (genera fallas). `chaos_monkey` excluye a los watchdogs en sus propios targets (`CHAOS_EXCLUDE`).

Del lado de los nodos, paquete nuevo `src/common/progress/`:

- Contador atómico global de mensajes procesados (`processed_count`).
- Listener UDP que responde pings (puerto fijo `WD_NODE_PORT`, default 9100).
- **Generation counter**: se incrementa en cada arranque del proceso y viaja en el pong. Permite distinguir proceso viejo de proceso reiniciado.
- El listener se levanta **antes** de conectar a RabbitMQ, de modo que un nodo recién reiniciado responde pongs desde el primer segundo.
- Inicialización en 1–2 líneas por `main.go` (mismo patrón que `ready.Mark()`).
- Workers: el incremento de `processed_count` se engancha en el ack del middleware (`src/common/middleware/`), cubriendo a todos los workers sin tocar su lógica. Gateways/routers: se incrementa por mensaje de cliente procesado.

## 4. Protocolo ping/pong UDP

Unicast (Docker bridge no garantiza multicast). Serialización binaria con `common/binio`.

**Ping** (watchdog → nodo, y watchdog → peer-watchdog):

```
{ magic, msg_type=PING, ping_seq, sender_id }
```

**Pong** (nodo → watchdog, a la dirección origen del ping; el nodo no necesita saber quién lo monitorea):

```
{ magic, msg_type=PONG, ping_seq, node_id, replica_id, processed_count, generation, timestamp }
```

- `timestamp` es **informativo**: ninguna decisión del protocolo depende del wall clock entre procesos.
- Timeouts y reintentos por ping gobernados por env vars (sección 9).
- Los mensajes de Bully (ELECTION/OK/COORDINATOR) **no** van por este canal: van por TCP con entrega confiable (sección 5). UDP queda exclusivamente para liveness.

## 5. Bully y estabilidad del liderazgo

- Membership estática por env var: `WD_PEERS=watchdog_1:9101,watchdog_2:9101,watchdog_3:9101` (puerto TCP de control, distinto del puerto de pings a nodos).
- Identidad numérica `WD_ID ∈ {1,2,3}`. El mayor ID vivo es líder.
- **Disparo de elección:** al arrancar; cuando un watchdog detecta (con sus propios pings) que el coordinador dejó de responder; o cuando recibe ELECTION de un peer con ID menor (responde OK y lanza su propia elección hacia arriba).
- **Elección (bully estándar sobre TCP):** el iniciador manda ELECTION a todos los peers con ID mayor. Si alguno responde OK en `WD_ELECTION_TIMEOUT`, espera a que ese peer complete la elección. Si nadie responde, se autoproclama coordinador mandando COORDINATOR a todos y asume el liderazgo.
- **Modo observador al reincorporarse:** un watchdog que vuelve de un reinicio (propio proceso recién arrancado) entra en modo observador por `WD_REJOIN_OBSERVER_PERIOD`: escucha COORDINATOR y no lanza elección. Si vence el período sin coordinador, lanza elección. Evita que un watchdog de ID mayor que regresa le robe el liderazgo al líder vigente sano (anti-flap).
- **Época de liderazgo:** la época se identifica por el `WD_ID` del líder (`epoch_lider`). Se guarda en cada intención del WAL para que un líder nuevo purgue las intenciones ajenas (sección 7). Sin wall clock entre watchdogs.
- **Solo el líder ejecuta acciones correctivas** sobre contenedores. Los no-líderes siguen pineando (mantienen estado de progreso fresco) y reportan fallas, pero no actúan.

## 6. Detección y acción correctiva

**Detección local a la slice.** Cada watchdog evalúa sus propios pings:

- **Nodo caído:** `WD_MISSED_PINGS` pings consecutivos sin respuesta.
- **Nodo colgado:** pongs activos pero `processed_count` sin cambios durante `WD_NO_PROGRESS_WINDOW`, **y** al menos otro nodo de la misma slice avanzó su contador en esa misma ventana. La cláusula comparativa evita dos falsos positivos deterministas: (a) fin del dataset — toda la slice queda en cero a la vez, nadie se marca; (b) nodo recién iniciado que aún no recibió trabajo — no hay evidencia de que esté atascado. Si toda la slice está quieta, no se declara colgado a nadie (una parada global no es recuperable reiniciando un solo nodo; ver limitaciones).

**Fault report.** El detector no actúa: manda un reporte TCP al líder:

```
{ msg_type=FAULT_REPORT, node_id, tipo: NO_RESPONDE | SIN_PROGRESO, generation_observada, evidencia }
```

**Verificación por el líder.** Ante un fault report, el líder hace `WD_ACTION_VERIFY_PINGS` pings de verificación al nodo por su cuenta:

- El nodo responde con progreso normal → descarta el reporte (era falso positivo de congestión).
- Confirma la falla → procede.

**Excepción para peers watchdog:** si el líder detecta con sus propios pings que un peer cayó, lo revive directamente (kill + start) sin fault report intermedio — es su propia slice de supervisión.

**Acción: kill + start uniforme.** Siempre `KillContainer` (no-op si ya está detenido) seguido de `StartContainer`, usando `src/common/docker/client.go`. No se consulta estado de Docker para decidir; Docker solo ejecuta.

**Coalescing.** Mientras un nodo tiene una intención de restart abierta en el WAL o está en cooldown (`WD_RESTART_COOLDOWN` desde su último restart), los fault reports nuevos para ese nodo se coalescan: se loguean, no se apilan acciones.

**Anti-flapping y falla permanente.** El líder lleva por nodo un contador en memoria de intentos consecutivos sin éxito (un restart se considera exitoso cuando el nodo vuelve a responder pings con la nueva generation). Al llegar a `WD_MAX_RESTART_ATTEMPTS`:

- El nodo se marca **fallido permanentemente**: se loguea en error y se dejan de ejecutar (y de aceptar) restarts para él.
- Sale de ese estado al expirar `WD_FAIL_BACKOFF` (default 10m) o ante un reset manual (suficiente con reiniciar al líder: los contadores son memoria, el WAL no persiste marcas de falla).

## 7. Write-ahead log y período de gracia

El líder es stateless salvo por el WAL en `STATE_DIR` (`$STATE_DIR/watchdog_<id>/wal/`), que sobrevive a su propio kill + start (filesystem del contenedor).

**Registro de intención.** Antes de ejecutar un restart, el líder escribe atómicamente (reutilizando/extendiendo `common/state.WriteAtomic`, que ya hace write-temp + fsync + rename) el archivo `intents/<nonce>.intent`:

```
RESTART_INTENT { node_id, nonce, epoch_lider, generation_esperada, timestamp }
```

- `nonce`: identificador único de la intención (p.ej. UUID o secuencia local).
- `epoch_lider`: `WD_ID` del líder que escribió la intención. Al asumir el liderazgo se purgan las de otros IDs.
- `generation_esperada`: generation que el proceso objetivo tenía cuando se declaró la falla (la del proceso que se quiere matar). Un proceso reiniciado incrementa su generation al arrancar, de modo que `!= generation_esperada` siempre significa "ya fue reiniciado".
- `timestamp`: informativo.

**Cierre.** Después de confirmado el start (el nodo responde pings con generation distinta a `generation_esperada`), el líder elimina el archivo de intención. El cierre es un `Remove`, no una escritura: si el líder crashea entre el start y el Remove, la intención queda abierta y el camino de recuperación la trata como pendiente (fail-open hacia redo, sección 7c).

**Recuperación al asumir el liderazgo.** Cuando un watchdog asume el liderazgo:

1. Lee el WAL y **purgue las intenciones cuya `epoch_lider` no sea su `WD_ID`** (quedaron de un líder distinto; no son accionables, aunque se loguean). Purgar es seguro porque la detección es continua: el dueño de la slice del nodo sigue pineando y reenvía fault report; si el líder nuevo también lo pinea (peers watchdog), lo detecta por sí mismo. La acción se recupera por detección, no por el registro.
2. Por cada intención propia sin cierre (incluidas las de una tenencia anterior del mismo `WD_ID`), **no ejecuta el restart de inmediato**: entra en espera de `WD_START_GRACE` pineando al nodo:
   - Pong con `generation == generation_esperada` → el proceso original sigue vivo (el restart anterior nunca se concretó o no hacía falta) → **cierra sin actuar**.
   - Pong con `generation != generation_esperada` → alguien ya lo reinició → **cierra sin actuar**.
   - Vence `WD_START_GRACE` sin pongs → ejecuta **kill (no-op si está parado) + start** (redo idempotente) y cierra la intención.

**Semántica del período de gracia.** `WD_START_GRACE` es el período mínimo de espera antes de reintentar un start no confirmado: cubre el arranque lento del proceso (listener UDP primero, reconexión AMQP después) sin penalizar la recuperación.

**Casos borde explícitos:**

a. **Líder muere entre kill y start** → el contenedor objetivo queda parado. El nuevo líder encuentra la intención abierta, espera `WD_START_GRACE` sin pongs, y el redo (kill no-op + start) lo levanta.

b. **WAL corrupto o incompleto** (crash a mitad de escritura) → la escritura atómica (temp + fsync + rename) hace que un archivo parcial nunca aparezca con el nombre final; al leer, cualquier registro que no decodifique limpio se descarta y se loguea. Efecto: se trata como intención ausente. Fail-open hacia redo: peor caso, un fault report futuro re-dispara la acción.

c. **Agotados `WD_MAX_RESTART_ATTEMPTS`** → nodo marcado fallido, se loguea y no se reintenta hasta expirar `WD_FAIL_BACKOFF` o reiniciar al líder (reset manual).

## 8. Modelo de concurrencia del watchdog

El watchdog es altamente concurrente por naturaleza: múltiples nodos pineados en paralelo, timers de gracia/cooldown/elección corriendo simultáneamente, y red UDP/TCP entrante y saliente. Reglas del modelo:

- **Una goroutine por responsabilidad, comunicación por channels.** Patrón actor liviano: ninguna espera bloquea a otra. Prohibido `time.Sleep` en el camino de procesamiento de eventos: toda espera es `select` sobre `time.Timer`/`time.Ticker` + canales de eventos + `ctx.Done()` (shutdown por señal, como `chaos_monkey`).
- **Goroutines del watchdog:**
  1. *Pinger*: una goroutine por nodo pineado (slice + peers). Cada una corre su propia máquina de estados del nodo (vivo / sospechoso / caído / colgado / en gracia / en cooldown) y emite eventos por channel (`missedPing`, `progressStalled`, `recovered`).
  2. *Pong receiver*: un único socket UDP de escucha; al llegar un pong, lo despacha por channel a la goroutine del nodo correspondiente (lookup por `node_id`). Un socket, no uno por nodo.
  3. *Election state machine*: una goroutine serializa todo lo referente a bully (ELECTION/OK/COORDINATOR por TCP). Recibe eventos de pérdida de coordinador y de mensajes entrantes por channels; los timeouts de elección son `time.Timer` canceleables.
  4. *Action executor* (solo activo en el líder): una goroutine consume la cola de fault reports y de auto-detección, hace la verificación (`WD_ACTION_VERIFY_PINGS`), escribe el WAL, ejecuta kill + start y arma los timers de gracia/cooldown. **Ser la única goroutine que muta contenedores es lo que garantiza el coalescing sin locks**: las decisiones se serializan naturalmente.
  5. *Control listener*: acepta conexiones TCP de peers (bully y fault reports) y las encola como eventos.
  6. *WAL reaper/recovery*: al asumir el liderazgo, corre la recuperación del WAL (sección 7) en su propia goroutine, sin bloquear pings ni elección.
- **Estado compartido mínimo y explícito**: tablas de estado de nodos y peers protegidas por `sync.Mutex` solo donde el lookup del despachador lo requiera; la lógica de decisión vive en la goroutine dueña del estado (share memory by communicating, no al revés).
- **Cancelación**: pérdida de liderazgo (recibir COORDINATOR de otro o asumir rol no-líder) cancela vía contexto al action executor y a los timers de gracia pendientes; los timers se recrean si se recupera el liderazgo.
- **Prueba obligatoria en unitarios**: el modelo debe ser testeable con `-race`; los tests de bully, WAL y detección corren con la red en loopback y canales, sin sleeps globales (se inyectan los timers o se usa clock controlado).

## 9. Configuración (env vars del watchdog)

Convención: `getEnvOrDefault` + `time.ParseDuration` (mismo patrón que `CHAOS_INTERVAL`/`CHAOS_COOLDOWN` en `chaos_monkey`). Todas tienen defaults; el compose fija las explícitas y el resto cae por default.

| Variable | Default | Gobierna |
|---|---|---|
| `WD_ID` | — (requerida) | Identidad numérica del watchdog (1, 2, 3). Ordena el bully. |
| `WD_PEERS` | — (requerida) | CSV `host:puerto` de los peers para bully (TCP). |
| `WD_NODES` | — (requerida) | CSV `host:puerto` de los nodos de su slice para ping/pong (UDP). |
| `WD_PING_INTERVAL` | `2s` | Intervalo entre rondas de ping a los nodos de su slice. |
| `WD_PING_TIMEOUT` | `1s` | Timeout de cada ping UDP. |
| `WD_MISSED_PINGS` | `3` | Pings perdidos consecutivos para declarar un nodo caído. |
| `WD_NO_PROGRESS_WINDOW` | `30s` | Tiempo sin cambios en `processed_count` para declarar nodo colgado (con carga en curso). |
| `WD_START_GRACE` | `20s` | Período mínimo de espera antes de reintentar un start no confirmado (redo del WAL). |
| `WD_RESTART_COOLDOWN` | `60s` | Tiempo mínimo entre restarts del mismo nodo (anti-flapping). |
| `WD_MAX_RESTART_ATTEMPTS` | `5` | Reintentos consecutivos antes de marcar el nodo fallido permanentemente (solo loguear). |
| `WD_FAIL_BACKOFF` | `10m` | Tiempo tras el cual un nodo marcado fallido vuelve a ser elegible para restart. |
| `WD_ELECTION_TIMEOUT` | `5s` | Timeout de espera de respuestas en una elección bully. |
| `WD_REJOIN_OBSERVER_PERIOD` | `10s` | Modo observador de un watchdog que vuelve de un reinicio antes de lanzar elección. |
| `WD_ACTION_VERIFY_PINGS` | `3` | Pings de verificación que el líder hace ante un fault report antes de actuar. |
| `WD_PONG_PORT` | `9100` | Puerto UDP donde cada nodo escucha pings (listener de `common/progress`). |
| `WD_CONTROL_PORT` | `9101` | Puerto TCP de control entre watchdogs (bully + fault reports). |
| `WD_DOCKER_SOCKET` | `/var/run/docker.sock` | Socket del daemon Docker para kill/start. |
| `STATE_DIR` | `/var/lib/tp-state` | Base del WAL (ya usado por el resto del sistema). |

## 10. Integración con el sistema

- **Compose / escenarios:** servicios `watchdog_1/2/3` agregados a `scripts/gen_scenario.py` y a los `scenarios/*.yaml`, con `WD_ID`, `WD_PEERS`, `WD_NODES` (slice), healthcheck `/tmp/ready`, y el volumen del socket de Docker montado **solo en los watchdogs**: `/var/run/docker.sock:/var/run/docker.sock`. Sin DinD.
- **Sin políticas `restart:`** en los servicios monitoreados: el revive es siempre el líder vía kill + start, que es lo que se demuestra. (Si se agregara `restart: always`, el daemon competiría con el líder.)
- **Estado de los nodos:** `STATE_DIR` queda en filesystem del contenedor (sin volúmenes nuevos): un nodo reiniciado con `kill`/`start` recupera sus snapshots (`common/state`) y RabbitMQ reentrega mensajes no ack-eados.
- **chaos_monkey:** queda como está; se agrega `watchdog` a `CHAOS_EXCLUDE` por defecto (hoy excluye `rabbitmq,client,chaos_monkey`). En la demo puede matarse un watchdog manualmente para mostrar re-elección + resurrección por los peers.
- **Gateway/router:** responden pongs como cualquier nodo; sus `processed_count` reflejan mensajes de cliente. El failover de clientes entre gateways ya lo hace el router existente; este subsistema no lo altera.

## 11. Limitaciones conocidas

- Si mueren los 3 watchdogs, el sistema queda sin supervisión hasta `docker compose up` manual (no hay cuarto vigilante). Aceptado: es el límite recursivo del problema.
- Si muere permanentemente (agotados reintentos) un watchdog, su slice queda sin monitoreo. Aceptado para la escala del TP; un watchdog caído lo reviven los peers, así que el caso exige falla repetida sostenida.
- Los contadores de reintentos viven en memoria del líder: un cambio de líder los resetea. El WAL no persiste marcas de falla (decisión deliberada, fail-open).
- `words_shared` y `top20_reducer` no tienen `REPLICA_ID` en el compose actual; el `node_id` del pong usa el formato establecido por `common/state.ResolveDir` (`<nodo>_<id>`), con lo que no hay ambigüedad de identidad.

## 12. Testing y demo

- **Unitarios (convención `*_test.go` del repo, sin dependencias externas):**
  - `common/progress`: listener responde pong con contador y generation; responde al ping del remitente correcto; levanta antes de RabbitMQ.
  - Codec ping/pong y de mensajes de bully con `binio`.
  - Bully: elección con 3 miembros en loopback TCP; escenario líder caído; observador anti-flap al reincorporarse; epoch distinto purgea WAL ajeno.
  - WAL: escritura atómica, recuperación con intención abierta, redo tras gracia sin pongs, cierre sin actuar si `generation == generation_esperada`, archivo corrupto tratado como ausente, coalescing con intención abierta, cooldown y `WD_MAX_RESTART_ATTEMPTS`.
  - Detección: nodo caído (missed pings), nodo colgado (contador estático con carga).
- **Integración (manual, escenario del Makefile):**
  1. `make up` con el escenario completo; verificar en logs un único COORDINATOR y pings regulares.
  2. `make chaos-kill TARGET=parser_2` → el sistema completa las queries igual; parser_2 vuelve solo.
  3. Mata al líder (mayor `WD_ID`) → re-elección visible en logs, el nuevo líder lo revive; las queries en curso no se pierden.
  4. Mata un watchdog no-líder → el líder lo revive tras detectarlo.
  5. Líder entre kill y start: pausar el proceso del líder en la ventana crítica (o matarlo justo tras un fault report confirmado) → el nuevo líder reduece el start vía WAL.

## 13. Fuera de alcance

- Replicación de estado entre gateways (ya existe `gateway_control`), failover de RabbitMQ, re-partición dinámica de slices, métricas por tipo de nodo en el pong (solo contador genérico + generation), y UI/monitor externo.
