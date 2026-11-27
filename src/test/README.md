# parser_batches

Mide cuántos batches del parser salen **vacíos** en cada camino (Q1, bio,
abstract) si el parser publicara siempre a los 3, aunque alguno no tenga datos.

Lee el dataset igual que el cliente (batches de 500 artículos) y clasifica cada
batch con la misma lógica del parser (`parser.GroupByClass`). No levanta
RabbitMQ, docker ni ningún otro nodo.

## Requisitos

- Go instalado, la versión que pide `src/go.mod`.
- El dataset en algún lugar del disco: una carpeta con `.parquet` (o `.csv`),
  o un archivo suelto. Puede estar dentro o fuera del repo.

## Cómo correrlo

Desde la carpeta `src` (donde está el `go.mod`):

```
git checkout measure-parser-empty-batches
cd src
go run ./test/parser_batches <ruta al dataset>
```

Ejemplos:

```
go run ./test/parser_batches ../datasets/full
go run ./test/parser_batches C:\ruta\a\wikipedia\full
go run ./test/parser_batches ../datasets/full/archivo.parquet
```

Si la carpeta tiene `.parquet` y `.csv`, lee solo los `.parquet`, como el
cliente. Para otro tamaño de batch: `-batch N` (por defecto 500, igual que
`BATCH_SIZE` del cliente):

```
go run ./test/parser_batches -batch 1000 ../datasets/full
```

## Salida

```
batches: 12345 (batch size 500)
q1:       with data: 12340, empty: 5 (0.04%)
bio:      with data: 11000, empty: 1345 (10.89%)
abstract: with data: 12345, empty: 0 (0.00%)
```

- `batches`: total de batches que entrarían al parser.
- `with data`: batches que llevan al menos un artículo para ese camino.
- `empty`: batches que, publicando siempre a los 3, saldrían vacíos por ese
  camino, y su porcentaje sobre el total.

(Los números de arriba son de ejemplo.)

# confirm_cost

Mide cuánto cuesta esperar los **publisher confirms** en el middleware, y
cuánto se gana subiendo el prefetch o agrupando mensajes.

Un nodo artificial consume mensajes, publica 1 o 3 salidas por cada uno
(fanout) y hace el ACK. No procesa nada: mide solo el middleware. Usa código
real: `confirm_cost/unconfirmed` y `confirm_cost/confirmed` son copias tal cual
del middleware antes y después del commit `a97685a` de `protocol_dedup`, y
`confirm_cost/grouped` es un prototipo con prefetch y grupos.

## Casos

| Caso | Prefetch | ACK | Confirm |
|---|---|---|---|
| `BenchmarkNode/unconfirmed` (antes) | 1 | uno por mensaje | ninguno |
| `BenchmarkNode/confirmed` (ahora) | 1 | uno por mensaje | se espera cada envío |
| `BenchmarkPrefetch/prefetch=10` y `=50` | 10 / 50 | uno por mensaje | se espera cada envío |
| `BenchmarkGroupCommit/group=10` y `=50` | 10 / 50 | uno por grupo | todos juntos por grupo |

Cada uno con fanout 1 y 3: 12 casos. Además, `TestRejectedMessage`: si el
broker rechaza un mensaje, sin confirm el envío devuelve `nil` (se pierde sin
aviso) y con confirm devuelve error.

Para leerlo, de una fila a la siguiente cambia una sola cosa:
`unconfirmed` → `confirmed` es el costo del confirm, `confirmed` →
`Prefetch` la ganancia del prefetch, y `Prefetch` → `GroupCommit` lo que suma
agrupar.

## Cómo correrlo

Primero, desde la raíz del repo, levantar RabbitMQ y esperar unos 35 s:

```
docker compose up -d rabbitmq
```

Después, desde `src`, **una** de estas dos:

**Windows o Mac** (con Docker Desktop): correrlo dentro de la red de docker.
Desde Windows directo contra `localhost` da tiempos unas 10 veces más altos,
por el proxy del puerto de Docker Desktop, y no sirven para comparar.

```
docker run --rm --network tp-wikimedia_distri_net -v "${PWD}:/src" -w /src --env-file test/confirm_cost/confirm_cost.env golang:1.27-alpine go test ./test/confirm_cost/ -v -bench . -benchtime=1000x
```

Las variables están en `test/confirm_cost/confirm_cost.env`.

**Linux nativo**: alcanza con Go local.

```
go test ./test/confirm_cost/ -v -bench . -benchtime=1000x
```

### Otro tamaño de mensaje

Por defecto cada mensaje pesa 256 KiB (un batch de abstracts). Para otro
tamaño, cambiar `CONFIRM_COST_SIZE` (en bytes) en
`test/confirm_cost/confirm_cost.env`. En Linux nativo, pasarla en el comando:
`CONFIRM_COST_SIZE=10000000 go test ...`.

Con mensajes grandes hay que bajar `-benchtime` (mensajes por caso), porque la
cola se llena entera en la memoria del broker antes de medir. Si no entra en
1 GiB, el caso se saltea y dice qué valor usar (con 10 MB, `-benchtime=100x`).

## Salida

- `ms/msg`: milisegundos que tarda el nodo en procesar **un** mensaje
  (recibirlo, publicar sus salidas y hacer el ACK). Menos es mejor.
- `msg/s`: mensajes procesados por segundo. Más es mejor.
- `ns/op` lo imprime siempre `go test`; es lo mismo que `ms/msg` en
  nanosegundos, se puede ignorar.

```
BenchmarkNode/confirmed/fanout=1-4         1000   3464267 ns/op   3.464 ms/msg   288.7 msg/s
BenchmarkGroupCommit/group=50/fanout=1-4   1000   2094089 ns/op   2.094 ms/msg   477.5 msg/s
```
