# Watchdogs — TCP persistente y monitor exclusivo del líder

**Fecha:** 2026-11-28
**Estado:** diseño aprobado; pendiente de revisión del spec escrito
**Spec base:** `2026-11-23-watchdog-cluster-design.md`

## 1. Contexto y objetivo

El primer diseño usa heartbeats UDP entre watchdogs, reparte los nodos entre réplicas y envía fault reports al líder. Este rediseño simplifica esas responsabilidades:

- Los watchdogs mantienen conexiones TCP persistentes entre sí. La desconexión detecta la caída y las mismas conexiones transportan Bully.
- Solo el líder monitorea todos los nodos de procesamiento mediante ping/pong UDP. Los seguidores quedan disponibles para failover.
- El líder lanza una goroutine persistente por nodo; las esperas de pongs son concurrentes.
- Las detecciones y los eventos de recuperación llegan al executor por channels. Una única goroutine ejecuta acciones Docker.

El sistema sigue siendo stateless: no hay WAL ni replicación del estado de monitoreo. Un nuevo líder reconstruye el estado mediante conexiones y pings nuevos.

## 2. Alcance y precedencia

**Dentro:**

- Malla TCP persistente entre los tres watchdogs, con handshake, reconexión y Bully.
- Activación y cancelación del monitoreo UDP según el liderazgo.
- Listener UDP y contador de progreso en workers, gateways y router.
- Detección de nodos caídos y sin progreso.
- Reinicio de nodos y watchdogs mediante kill + start, con gracia, cooldown, reintentos y backoff.
- Configuración y Compose para la topología centralizada.

**Fuera:**

- Monitoreo de `rabbitmq`, `client` y `chaos_monkey`.
- Particiones fijas o dinámicas de nodos.
- Fault reports entre watchdogs y pings de verificación provocados por reportes.
- Persistencia del estado de liderazgo, detección o acciones.

Este spec reemplaza la supervisión UDP entre watchdogs de M1 y M2, el reparto y los fault reports de M3, y el rebalanceo de M4. Los requisitos no mencionados aquí —observador anti-flap, generaciones, acciones idempotentes y pruebas con `-race`— se conservan.

## 3. Componentes

### 3.1 `PeerMesh`

Mantiene una conexión TCP full-duplex por par de watchdogs. Se encarga de handshake, lectura, escritura, cierre y reconexión. Publica mensajes de control y transiciones `PeerUp`/`PeerDown`; no decide elecciones ni acciones.

### 3.2 `Election`

Conserva una goroutine propietaria de toda la máquina de estados Bully. Recibe controles y eventos de conectividad por channels y publica `LeaderChange`. Los mensajes de un peer caído quedan descartados hasta su `PeerUp`.

### 3.3 `NodeMonitor`

Existe solo durante un período de liderazgo propio. Contiene un receptor UDP, una goroutine persistente por nodo y un loop que agrega muestras de progreso por rol. Cada pinger posee el estado de conectividad de su nodo y espera respuestas mediante un channel propio; el loop del monitor evalúa la falta de progreso sin compartir mapas entre pingers.

### 3.4 `ActionExecutor`

Existe solo durante un período de liderazgo propio. Una única goroutine consume `chan ExecutorEvent` y es la única que muta estado de restarts o llama a Docker. No se consulta Docker para determinar liveness.

### 3.5 Orquestador

Conecta los componentes y administra sus contextos:

```text
TCP → PeerMesh → Election → LeaderChange
                    │
                    ├─ self líder: iniciar NodeMonitor + ActionExecutor
                    └─ otro líder: cancelar ambos

NodeMonitor / PeerMesh → chan ExecutorEvent → ActionExecutor → Docker
```

Al asumir el liderazgo se programan los peers que ya estén caídos; no hace falta esperar otra desconexión.

## 4. TCP entre watchdogs

### 4.1 Topología y conexión

- Hay una conexión por par, no una por mensaje ni una por dirección.
- El menor `WD_ID` inicia la conexión y realiza los reintentos cada `WD_RECONNECT_INTERVAL`.
- El mayor ID acepta la conexión. Un intento en la dirección contraria se rechaza para evitar duplicados.
- Ambos extremos habilitan TCP keepalive con período `WD_TCP_KEEPALIVE`.
- `WD_PEERS` conserva el formato CSV `host:puerto` e incluye al propio watchdog; `WD_CONTROL_PORT` es el puerto de escucha.

### 4.2 Handshake y controles

Al conectar, ambos extremos envían inmediatamente:

```text
HELLO {from_id, generation}
```

Dial y handshake usan `WD_ELECTION_TIMEOUT` como deadline. El receptor valida magic, tipo, ID conocido, dirección permitida y peer esperado. Si la validación falla, cierra sin publicar `PeerUp`.

Después del handshake se elimina el deadline de handshake y se aceptan frames:

```text
ELECTION {from_id}
OK {from_id}
COORDINATOR {from_id}
```

Todos los frames TCP conservan magic y prefijo de longitud. `generation` es un valor distinto en cada arranque del proceso; permite descartar conexiones viejas y confirmar restarts.

### 4.3 Desconexión y escritura

- `EOF`, error de lectura o escritura, cierre local o handshake inválido llevan a una única transición `PeerDown` por conexión activa.
- Una conexión reemplazada o de generación vieja no puede volver a marcar caída a la conexión vigente.
- Una reconexión con handshake válido publica `PeerUp` y limpia el fencing del peer.
- Cada peer tiene un channel de escritura y una única goroutine escribe en su conexión. Un channel lleno o una conexión que no admite escrituras se cierra y sigue el camino normal de desconexión; los controles no se descartan silenciosamente.
- Si un peer está desconectado, los controles para él no se encolan. Los timeouts de Bully absorben esa ausencia como lo hacen actualmente.

La caída del líder limpia el líder y dispara una elección, salvo durante el observador o si ya hay una elección activa. El líder vigente reenvía `COORDINATOR` cuando un peer se recupera.

## 5. UDP entre líder y nodos

### 5.1 Protocolo

```text
PING  {seq}
PONG  {seq, node_id, processed_count, generation, timestamp}
```

- Los campos usan `common/binio` y big endian; `node_id` es un string con longitud prefijada.
- `timestamp` es informativo y no participa en decisiones.
- Los decoders rechazan mensajes truncados, tipos incorrectos, identidades inválidas y bytes sobrantes.
- UDP acepta datagramas de hasta 4 KiB y `node_id` de hasta 255 bytes; el límite de frames TCP no se reutiliza como límite de datagramas.

### 5.2 Identidad y socket

`WD_NODES` es una lista CSV `container:puerto`, completa, ordenada e idéntica en los tres watchdogs. El host es también el `node_id` y el nombre estable del contenedor, por ejemplo `parser_1:9100`.

El líder abre un socket UDP con puerto local efímero. Los nodos responden a la dirección origen del ping, por lo que no necesitan conocer al líder. Al perder el liderazgo se cierra ese socket. No existe `WD_HEARTBEAT_PORT`.

### 5.3 Concurrencia y matching

- El monitor crea una goroutine persistente por nodo y un único receptor UDP.
- Cada pinger tiene ticker, timeout, máquina de estados y channel de pongs propio.
- El receptor despacha por `seq`; el pinger valida que el `node_id` sea el esperado. Secuencias desconocidas, atrasadas o de otro nodo se descartan.
- Una entrada pendiente se elimina al recibir el pong, expirar o cancelar. Ningún pinger espera a otro.
- Cada pong válido genera una `ProgressSample` en el channel del monitor. El loop del monitor registra el último avance de cada nodo y rol usando su reloj monotónico local; un cambio de generación reinicia esa línea de base.
- Los envíos al monitor y al executor usan `select` con el contexto del período de liderazgo. No hay `select/default` que descarte una caída, muestra o recuperación única.
- DNS o direcciones inválidas cuentan como ping perdido y se reintentan en el próximo tick.

### 5.4 Estados de un nodo

- **Sospechoso:** primer ping consecutivo sin pong válido.
- **Caído:** alcanza `WD_MISSED_PINGS`; emite un restart con razón `down`.
- **Recuperado:** un pong válido después de caído; emite una recuperación con la generación observada.
- **Sin progreso:** el loop del monitor comprueba periódicamente que `processed_count` permanece igual durante `WD_NO_PROGRESS_WINDOW` mientras otra réplica del mismo rol avanza dentro de esa misma ventana. Emite un restart con razón `stalled`.

El rol se obtiene del `node_id` eliminando el sufijo `_<número>`; `parser_1` y `parser_2` pertenecen al mismo rol. Un rol con una sola réplica no genera detecciones `stalled`, porque falta evidencia comparativa. Si todo el rol está quieto, tampoco se declara colgado.

Una réplica solo puede declararse `stalled` si procesó al menos un ítem en su generación vigente (cambio de generación reinicia esa evidencia). Una réplica que se trabó antes de su primer trabajo no es `stalled`, aunque su sibling avance: el trade-off aceptado es que esa falla queda cubierta por el camino de caída por timeouts (`WD_MISSED_PINGS`), y a cambio una réplica recién reiniciada e idle nunca se reinicia en cascada por el solo hecho de que su sibling esté ocupado.

Los pings continúan durante gracia y cooldown; el executor decide si una detección debe producir otra acción.

## 6. Liderazgo y acciones

### 6.1 Períodos de liderazgo

Cada `LeaderChange` que convierte al proceso en líder crea un contexto nuevo, un monitor, un executor y sus channels. Reconocer a otro líder cancela ese contexto y espera la finalización de las goroutines antes de permitir otro período.

El nuevo líder comienza con contadores de nodos y acciones en cero. El monitoreo continuo vuelve a detectar cualquier falla pendiente. Los peers ya desconectados se programan al asumir.

### 6.2 Eventos del executor

Un único channel transporta eventos con `Kind`, `TargetID`, `TargetKind`, razón, generación observada y `CycleID`. El executor incrementa el `CycleID` al comenzar cada restart o backoff; los eventos de timers con un ciclo anterior se ignoran. Los tipos son:

- `restart_requested`
- `recovery_observed`
- `grace_expired`
- `backoff_expired`

El channel es acotado y los productores esperan con cancelación; no se pierden eventos por un `default`. Los timers envían sus vencimientos al mismo channel, que serializa su procesamiento. Un restart solicitado para un peer que ya se recuperó antes de ejecutarse se descarta mediante su generación y el estado vigente.

### 6.3 Reinicio

Para cada `restart_requested` elegible:

1. Coalescar si el target está en gracia, cooldown o backoff.
2. Ejecutar `KillContainer` y después `StartContainer` mediante una interfaz pequeña sobre el cliente Docker existente.
3. Iniciar `WD_START_GRACE` y esperar una generación distinta a la observada antes del restart.
4. Confirmar con `recovery_observed`; limpiar el estado de restart y aplicar `WD_RESTART_COOLDOWN`.
5. Si vence la gracia sin confirmación, incrementar intentos y generar otro `restart_requested` mientras siga el liderazgo.
6. Al llegar a `WD_MAX_RESTART_ATTEMPTS`, mantener al target en backoff hasta `WD_FAIL_BACKOFF`.

Las operaciones kill + start son idempotentes y no consultan estado de Docker. Si el liderazgo cambia después de comenzar un kill, ese par puede finalizar con un contexto de finalización acotado; no se inician acciones nuevas desde el período cancelado. Esto evita dejar un target detenido por una cancelación entre kill y start.

Los watchdogs usan los mismos eventos y reglas. Su `TargetID` es `watchdog_<id>` y la recuperación llega mediante el `HELLO` TCP con generación nueva.

## 7. Errores, apagado y readiness

- Un error fatal de listener TCP o socket UDP se propaga al orquestador y cancela los componentes relacionados.
- Un error puntual de una conexión de peer la cierra y produce su desconexión; no detiene a los demás peers.
- Frames o datagramas inválidos se descartan con logs estructurados.
- Los errores Docker se loguean y siguen el ciclo de intentos; nunca se convierten en evidencia de liveness.
- No hay `time.Sleep` ni esperas bloqueantes en loops de eventos. Toda espera usa timers, channels, I/O con deadline o `ctx.Done()`.
- `/tmp/ready` se crea después de abrir el listener TCP y se elimina al terminar. El socket UDP de líder no es requisito de readiness de los seguidores.

## 8. Configuración

| Variable | Default | Uso |
|---|---|---|
| `WD_ID` | requerida | ID Bully y dirección de conexiones TCP. |
| `WD_PEERS` | requerida | CSV completo de watchdogs `host:puerto`. |
| `WD_NODES` | requerida | CSV completo de nodos `container:puerto`. |
| `WD_CONTROL_PORT` | `9101` | Listener TCP de peers. |
| `WD_RECONNECT_INTERVAL` | `1s` | Espera entre intentos del peer de menor ID. |
| `WD_TCP_KEEPALIVE` | `5s` | Período de keepalive TCP. |
| `WD_ELECTION_TIMEOUT` | `5s` | Esperas Bully. |
| `WD_REJOIN_OBSERVER_PERIOD` | `10s` | Observador anti-flap. |
| `WD_PING_INTERVAL` | `2s` | Intervalo entre pings por nodo. |
| `WD_PING_TIMEOUT` | `1s` | Espera máxima de cada pong. |
| `WD_MISSED_PINGS` | `3` | Pings perdidos para declarar caído. |
| `WD_NO_PROGRESS_WINDOW` | `30s` | Ventana sin avance para `stalled`. |
| `WD_START_GRACE` | `20s` | Espera de generación nueva tras restart. |
| `WD_RESTART_COOLDOWN` | `60s` | Intervalo mínimo entre restarts. |
| `WD_MAX_RESTART_ATTEMPTS` | `5` | Intentos antes de backoff. |
| `WD_FAIL_BACKOFF` | `10m` | Exclusión tras agotar intentos. |
| `WD_DOCKER_SOCKET` | `/var/run/docker.sock` | Socket usado solo por el executor. |
| `WD_PONG_PORT` | `9100` | Listener UDP en cada nodo. |
| `WD_NODE_ID` | requerida en nodos | Identidad y nombre estable del contenedor. |

Se eliminan `WD_HEARTBEAT_INTERVAL`, `WD_HEARTBEAT_TIMEOUT`, `WD_HEARTBEAT_PORT` y `WD_ACTION_VERIFY_PINGS`. Todas las duraciones e enteros se validan como positivos en el arranque; los puertos y direcciones comparten validadores consistentes.

## 9. Integración con nodos y Compose

- Nuevo `common/progress`: listener UDP, `processed_count` atómico y generación de arranque.
- El listener inicia antes de conectar a RabbitMQ. Un error de bind impide el arranque y se reporta; el cierre forma parte del apagado del nodo.
- Los workers incrementan `processed_count` en el ack del middleware. Gateways y router lo incrementan por mensaje de cliente procesado.
- Compose asigna `container_name` igual al `node_id` de cada target y agrega `WD_NODE_ID` y `WD_PONG_PORT`.
- Los watchdogs reciben la misma lista `WD_NODES` y montan `/var/run/docker.sock`; los demás servicios no lo montan.
- No se agregan políticas Docker `restart:` que compitan con el executor.

Logs mínimos nuevos o adaptados: `WD_PEER_UP`, `WD_PEER_DOWN`, `WD_MONITOR_STARTED`, `WD_MONITOR_STOPPED`, `WD_NODE_SUSPECTED`, `WD_NODE_DOWN`, `WD_NODE_STALLED`, `WD_NODE_UP`, `WD_RESTART_INTENT`, `WD_RESTART_EXECUTED`, `WD_RESTART_CONFIRMED`, `WD_RESTART_GRACE_EXPIRED`, `WD_PEER_MARKED_FAILED` y `WD_PEER_ELIGIBLE_AGAIN`. Todos incluyen `wd_id`; los eventos de target incluyen `target_id` y, cuando aplique, razón y generación.

## 10. Testing y criterios de aceptación

### 10.1 Unitarios e integración loopback

- Codecs: HELLO, controles y ping/pong de nodos; truncados, tipos inválidos y bytes sobrantes.
- PeerMesh: conexión, handshake, dirección duplicada, desconexión única, reconexión y cierre viejo sin afectar a la conexión vigente.
- Bully persistente: tres nodos, líder caído, elecciones simultáneas y observador sin robo de liderazgo.
- Liderazgo: seguidores sin pings UDP; failover cancela el monitor anterior y el nuevo líder monitorea la lista completa.
- Monitor: pongs fuera de orden, seq o identidad incorrecta, timeout concurrente, DNS inválido, caída, recuperación y stalled por rol.
- Concurrencia: un nodo que no responde no retrasa pings, pongs ni detecciones de los demás.
- Executor: orden de eventos, coalescing, kill + start, generación nueva, timers de `CycleID` anterior ignorados, gracia, reintento, cooldown, backoff y pérdida de liderazgo durante una acción.
- Toda la suite con `go test -race ./...`, más `go vet ./...` y `go build ./...`.

### 10.2 Demo Compose

1. Con los tres watchdogs vivos, solo el líder registra actividad de monitoreo UDP.
2. Matar un worker: el líder lo detecta por UDP y lo reinicia; las queries continúan.
3. Matar un watchdog seguidor: el líder detecta la desconexión TCP y lo reinicia sin nueva elección.
4. Matar al líder: los peers detectan TCP, eligen un sucesor, el sucesor monitorea todos los nodos y reinicia al líder anterior.
5. Reincorporar un watchdog de ID mayor: acepta al líder vigente durante el observador y no inicia un segundo monitor.

### 10.3 Criterios de aceptación

- La caída de un watchdog se detecta por desconexión TCP, sin heartbeats UDP entre peers.
- Bully utiliza las conexiones TCP persistentes y converge a un único líder en régimen.
- Solo el líder consulta nodos por UDP y solo su executor ejecuta acciones nuevas.
- Cada nodo tiene una goroutine de ping y esperas independientes; no existe espera serial entre nodos.
- Toda acción solicitada atraviesa el channel del executor y Docker solo se invoca desde esa goroutine.
- Ninguna decisión de liveness consulta Docker.
- La caída y reincorporación del líder no deja dos monitores activos en el mismo proceso ni robo de liderazgo durante el observador.
- La suite completa, vet y build pasan; la demo recupera workers y watchdogs sin intervención manual.

## 11. Limitaciones explícitas

- TCP detecta desconexiones, no un watchdog colgado que conserva una conexión sana. Keepalive cubre conexiones half-open, no liveness de lógica interna.
- Los seguidores no mantienen estado de progreso caliente: el failover reinicia la detección desde cero.
- Una partición de red puede producir líderes transitorios. Las acciones son idempotentes; el observador y la reconexión restablecen convergencia cuando la red se recupera.
- Si todos los watchdogs caen, no hay supervisor externo que los levante.
