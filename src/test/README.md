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
