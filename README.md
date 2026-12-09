# Wikipedia Pipeline Analysis

Sistema distribuido que analiza artículos de Wikipedia en inglés y en francés de acuerdo a cinco queries. Atiende a múltiples clientes en simultáneo, escala agregando réplicas en cada etapa y sigue funcionando cuando se caen nodos de forma abrupta en cualquier momento: detecta la caída, revive al nodo y al volver no se pierden ni se duplican batches ni resultados.

Está implementado en Go, con RabbitMQ como broker y un middleware propio que abstrae la comunicación basada en grupos.

## Queries

| Query | Resultado |
|---|---|
| Q1 | url y fecha de modificación de los artículos escritos en inglés hasta 2020 inclusive |
| Q2 | nombre, url e imagen de los artículos hasta 2020 que tengan "biography" o "biographie" entre sus secciones. La imagen se descarga de la API de Wikimedia |
| Q3 | palabras únicas que aparecen en algún abstract en inglés y en algún abstract en francés |
| Q4 | top 20 de palabras más usadas entre todos los abstracts, cada palabra cuenta una vez por abstract |
| Q5 | url y cantidad de palabras de los artículos a partir de 2021 que superan el promedio de los artículos hasta 2020 |

## Arquitectura

```
Cliente ──► Router ──► Gateway ──► Parser ─┬─► Results Q1
                                           ├─► Images Downloader ──► Results Q2
                                           └─► Tokenizer ─┬─► Split Words ─► Words Shared × R          (Q3)
                                                          ├─► Sum Q4 ─► Top 20 Reducer × R ─► Joiner  (Q4)
                                                          └─► Count Words ─┬─ ≤ 2020 ─► Sum Q5 ─► Avg Joiner ─┐
                                                                           │                                  ▼ promedio
                                                                           └─ ≥ 2021 ───────────────────► Filter Q5   (Q5)
```

- El cliente le pide un Gateway al **Router**, que le asigna el menos ocupado. Después el cliente envía sus batches a ese **Gateway**, que le devuelve los resultados.
- El **Parser** decide a qué rama va cada artículo y le manda a cada una solo los campos que usa su query.
- El **Tokenizer** normaliza los abstracts una sola vez y publica las mismas palabras para Q3, Q4 y Q5.
- Q3 y Q4 se particionan por `hash(client_id, palabra) mod R`: cada palabra de un cliente vive en una sola réplica.
- Cada componente corre en su propio contenedor y todos los nodos de procesamiento se comunican a través del broker.

## Tolerancia a fallos

### Modelo de fallas y supuestos

- **Fallas toleradas:** caída abrupta de cualquier nodo de procesamiento, de los Routers y de los watchdogs, siempre que quede al menos un watchdog vivo.
- **RabbitMQ no falla:** no se vigila ni se revive, y lo que está en sus colas no se pierde.
- **Mismo contenedor:** un nodo caído se revive con `docker start` del mismo contenedor, así que conserva su estado en disco.
- **Detección solo por comunicación:** la disponibilidad de un nodo se verifica hablando con él (heartbeats).
- **Configuración fija:** la cantidad de réplicas de cada etapa no cambia durante la vida de un cliente.

### Detección y recuperación de nodos caídos

- **Heartbeats:** el líder de los watchdogs le manda un ping por UDP a cada nodo. El pong trae cuántos mensajes recibió, procesó y descartó, así se detecta tanto un nodo caído (no contesta) como uno colgado (tiene mensajes nuevos pero no sube los procesados).
- **Malla de watchdogs:** tres réplicas conectadas por TCP. Solo el líder vigila y revive, para que no se pisen.
- **Elección de líder:** Bully con anti-flap. Un watchdog que reinicia primero espera un COORDINATOR sin disparar una elección, así no desplaza a un líder que está funcionando.
- **Reinicio:** el líder manda `SIGKILL` y después `start` por la API de Docker, con gracia de arranque, cooldown y máximo de intentos configurables.

### Procesamiento sin pérdidas ni duplicados

- **ID de batch:** el cliente numera sus batches y ese número viaja en todos los mensajes internos. Es la base de la deduplicación.
- **Una cola por réplica:** quien publica elige la réplica de destino, por sharding del número de batch o por hash de la palabra en las etapas particionadas. Un mensaje reentregado vuelve siempre a la misma réplica, que lo deduplica sola.
- **ACK después del confirm:** el orden en todos los nodos es procesar, publicar, esperar el publisher confirm, guardar (si tiene estado) y recién ahí hacer ACK.
- **Nodos sin estado:** Tokenizer, Split Words, Sum Q4, Count Words e Images Downloader solo transforman y son deterministas. Si caen antes del ACK, se reprocesa el batch y la copia la descarta el primer nodo con estado que la recibe.
- **Nodos con estado (`batchlog`):** cada batch se guarda junto con su efecto en un único registro antes del ACK, en un log append-only (WAL) con snapshots atómicos. Si un `SIGKILL` corta una escritura, al reiniciar se trunca el registro incompleto y se reconstruye el estado.
- **Exactly once hasta el cliente:** cada resultado lleva `(query, productor, número)`. El Gateway descarta los que ya entregó y el cliente deduplica cualquier paquete repetido antes de guardarlo.

### Cierre de clientes con fallas (ParsedEOF)

El nodo final no puede saber si un batch que falta quedó vacío o está demorado: eso solo lo sabe el Parser. Por eso cada réplica del Parser le manda a cada nodo final un **ParsedEOF** con la cantidad de batches con datos que le envió. El nodo final cierra al cliente cuando tiene el ParsedEOF de todos los Parsers y la cantidad de batches distintos coincide con la suma. Los duplicados no suman y el orden de llegada no importa.

### Load balancing y failover

- **Router replicado:** asigna a cada cliente el Gateway menos ocupado según los bytes que le faltan procesar y los clientes que atiende. El cliente conoce la lista de Routers y le pregunta a cualquiera que responda.
- **Failover de Gateway:** los Gateways replican entre sí el estado de las sesiones y cada cliente tiene su propia cola de resultados en el broker. Si su Gateway cae, el cliente le pide otro al Router con su mismo ID y reenvía el batch que quedó sin confirmar.

### Limpieza si un cliente cae

El Gateway detecta la desconexión sin cierre normal y manda un **ClientAbort** que se propaga por todo el pipeline. Cada nodo con estado borra únicamente los archivos de ese cliente y guarda un tombstone de 5 minutos, para descartar los mensajes que lleguen fuera de tiempo.

### Mock API en Q2

Si se acumulan 3 errores 429 de Wikimedia dentro de una ventana de 60 segundos, los downloaders pasan todos juntos a una API mock que genera JPEGs válidos, simula latencia con jitter y elige la imagen de forma determinista por URL. Al pasar el minuto prueban de nuevo la API real y vuelven solos. Cada request real tiene un timeout de 2 s.

## Escenarios de prueba

`scripts/fault_scenarios.sh` automatiza cinco escenarios: levanta el sistema con 3 réplicas por nodo, corre los clientes y valida los resultados con el checker.

| Escenario | Qué muestra |
|---|---|
| `chaos-random` | **Bajas al azar:** el chaos monkey mata un contenedor al azar cada 1 s y el líder los revive |
| `catastrophe` | **Catástrofe:** al minuto se matan a la vez todos los contenedores salvo RabbitMQ, los Gateways, los clientes y `watchdog_1`, que los revive |
| `leader` | **Elección de líder:** se mata al líder (`watchdog_3`) y luego a `watchdog_2`; cada nuevo líder es elegido y revive a los nodos que se matan después |
| `client-drop` | **Caída de clientes:** se mata un cliente a mitad de la ejecución y sus archivos se borran, mientras un cliente nuevo se procesa aislado |
| `duplication` | **Duplicación de mensajes:** el middleware publica dos veces el 25 % de los mensajes y la deduplicación absorbe todas las copias |
| `all` | Corre los cinco seguidos con un resumen PASS/FAIL |

`--chaos-after` suma el chaos monkey a cualquier escenario.

```sh
./scripts/fault_scenarios.sh chaos-random --build
```

Dataset, opciones, interfaces en vivo y validación de resultados: ver [FAULT-SCENARIOS.md](FAULT-SCENARIOS.md).

## Estructura

```
src/
  common/       protocolo, middleware, batchlog, modelo
  client/ router/ gateway/
  parser/ tokenizer/ split_words/ words_shared/ sum_q4/ top20_reducer/ top20_joiner/
  count_words/ sum_q5/ avg_joiner/ filter_q5/ images_downloader/ results_q1/ results_q2/
  watchdog/     heartbeats, elección de líder y reinicio
  chaos_monkey/
scripts/        fault_scenarios.sh, watch_*.sh, gen_scenario.py
```
