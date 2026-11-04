# Benchmark: mensaje compartido vs proyectado por destino

¿Conviene que el parser mande el artículo completo por el topic (`parsed_articles`) y que cada consumidor tome lo que necesita, o que serialice un mensaje por destino con solo los campos que ese destino usa?

| Estrategia | Qué publica el parser | Cómo llega |
|---|---|---|
| `shared` (hoy) | 1 batch por routing key con los 7 campos | Rabbit lo copia a cada cola bindeada |
| `projected` | 1 batch por destino: q1 `{url, date}`, abstract `{url, lang, date, abstract}`, bio `{url, name, image}` | por topic (key = destino) o directo a la cola |

Los dos usan el mismo codec (`codec.go`, mismo layout que `inner`) y la routing key del parser real (`parser.RoutingKey`). La única diferencia entre ellos son los campos que viajan.

## Correr

```sh
cd bench/serialization

# 1. Solo bytes, sin Rabbit
go run . -mode=sizes

# 2. CPU de serializar (parser) y deserializar (cada consumidor), sin Rabbit
go test -run '^$' -bench . -benchmem

# 3. De punta a punta por Rabbit, con el middleware del proyecto
docker compose up -d rabbitmq      # desde la raíz del repo
go run . -mode=all -repeat 3
```

Con datos reales (recomendado, porque el tamaño de `sections` y `abstract` decide el resultado):

```sh
go run . -mode=all -dataset ../../datasets/<archivo>.parquet -n 20000
BENCH_DATASET=../../datasets/<archivo>.parquet go test -run '^$' -bench . -benchmem
```

Sin `-dataset` se usan artículos sintéticos (`-abstract-len`, `-sections-len`; para los benchmarks, `BENCH_ABSTRACT` y `BENCH_SECTIONS`).

## Qué no mide

- El cálculo de la routing key (el parseo JSON de `sections` para `hasBio`). Lo hacen las dos estrategias igual, así que se calcula una vez afuera.
- El trabajo real de cada consumidor (por ejemplo, tokenizar). Solo se mide transporte y (de)serialización.
- La cola `bio` usa `true.*.*.true`, que es lo que plantea el plan. `filter_bio` todavía no consume del topic.
