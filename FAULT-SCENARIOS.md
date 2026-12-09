# Wikipedia Pipeline Analysis: escenarios de tolerancia a fallos

Cada escenario levanta el sistema completo, corre un escenario de fallas e imprime un resumen al final.
Todo se corre desde la raíz del repo.

## 1. Dataset

Poner los archivos `.parquet` en `datasets/full/`:

```
datasets/full/enwiki_namespace_0_00001.parquet
datasets/full/frwiki_namespace_0_00001.parquet
...
```

## 2. Correr un escenario

```sh
./scripts/fault_scenarios.sh <escenario> [opciones]
```

La primera vez hay que agregar `--build` para construir las imágenes:

```sh
./scripts/fault_scenarios.sh chaos-random --build
```

### Escenarios

| Escenario | Qué muestra | Interfaz |
|---|---|---|
| `chaos-random` | Un Chaos Monkey mata nodos al azar y los watchdogs los reviven | `watch_failures.sh` |
| `catastrophe` | Se matan ~43 nodos a la vez y el sistema se recupera solo | `watch_failures.sh` |
| `leader` | Se cae el watchdog líder dos veces y se elige uno nuevo: 3 → 2 → 1 | `watch_failures.sh` |
| `client-drop` | Se cae un cliente y su estado se borra en todas las etapas, sin afectar a los demás | `watch_abort.sh` |
| `duplication` | Se duplican mensajes en todas las etapas y los resultados siguen siendo correctos | `watch_ps.sh` |
| `all` | Corre los 5 escenarios seguidos y muestra PASS/FAIL | `watch_ps.sh` |

### Opciones

Sin opciones se usa 1 cliente, 3 réplicas por nodo y todos los parquets de `datasets/full/`.

Estas sirven para todos los escenarios:

| Opción | Qué hace | Default |
|---|---|---|
| `--subset N` | Usa solo los primeros N parquets (corrida más corta) | todos |
| `--clients N` | Cantidad de clientes. Cada uno procesa el dataset completo | 1 |
| `--split` | Con `--clients`, reparte los parquets entre los clientes | |
| `--data RUTA` | Otra carpeta de `datasets/`, con la ruta del contenedor (`/data/otra`) | `/data/full` |
| `--replicas N` | Réplicas de cada nodo | 3 |
| `--partitions N` | Particiones de Q3 y Q4 | 2 |
| `--build` | Reconstruye las imágenes. Hace falta después de cambiar código | |
| `--mock-images` | Usa la API de imágenes simulada (sin internet) | API real, mock si falla |
| `--keep-up` | Deja los contenedores corriendo al terminar | |
| `--skip-checker` | No valida los resultados | |

Estas son solo para algunos escenarios:

| Opción | Escenario | Qué hace | Default |
|---|---|---|---|
| `--kill-at SEG` | `catastrophe` | A los cuántos segundos mata todo | 60 |
| `--dup-rate X` | `duplication` | Proporción de mensajes duplicados (0 a 1) | 0.25 |
| `--chaos-after` | `catastrophe`, `leader`, `client-drop`, `duplication` | Arranca el Chaos Monkey cuando termina la falla principal | |
| `--interval DUR` | `chaos-random`, o con `--chaos-after` | Cada cuánto mata un nodo el Chaos Monkey (`500ms`, `2s`) | `1s` |

`client-drop` siempre usa al menos 3 clientes.

Ejemplos:

```sh
# Corrida corta: 5 parquets, 2 clientes que se reparten los datos
./scripts/fault_scenarios.sh chaos-random --subset 5 --clients 2 --split

# Catástrofe a los 30 s con 3 clientes
./scripts/fault_scenarios.sh catastrophe --kill-at 30 --clients 3

# Los 5 escenarios seguidos
./scripts/fault_scenarios.sh all --subset 5
```

> **Ojo con datasets chicos:** las fallas ocurren en momentos fijos (`leader` a partir de los 15 s, `client-drop` a los 40 s, `catastrophe` a los 60 s).
> Si los clientes terminan antes, la falla pasa con todo ya procesado. Usá más parquets o bajá `--kill-at`.

## 3. Interfaces en vivo

Abrirlas en **otra terminal** mientras corre el escenario. Se cierran con `Ctrl+C`.

```sh
./scripts/watch_ps.sh        # estado de cada contenedor y quién es el watchdog líder
./scripts/watch_failures.sh  # una línea por evento: caídas, reinicios y elecciones de líder
./scripts/watch_abort.sh     # para client-drop: cómo se borra el estado del cliente caído en cada etapa
```

- `watch_ps.sh` y `watch_abort.sh` aceptan `-i 0.5` (refrescar cada 0,5 s) y `--once` (una sola foto).
- `watch_failures.sh` acepta desde cuándo leer eventos, por ejemplo `5m` (default `2m`).
- `watch_failures.sh` busca los contenedores solo al arrancar. Abrilo después de que aparezca `[run] starting watchdogs`. Si el Chaos Monkey arranca después, cerralo y volvé a abrirlo.

Colores: **verde** = bien, **amarillo** = en proceso (arrancando, reiniciando, eligiendo líder), **rojo** = caído o abortado. Cada línea tiene además una etiqueta (`UP`, `DOWN`, `RESTART`, `ABORT`...) con el estado exacto.

## 4. Resultados y validación

Cada cliente deja sus resultados en `output/client_N/` (`q1.csv` … `q5.csv` y `images/`).

Al final, `fault_scenarios.sh` los valida con [tp-wikimedia-checker](https://github.com/distrisss/tp-wikimedia-checker), que tiene que estar clonado en la raíz del repo:

```sh
git clone https://github.com/distrisss/tp-wikimedia-checker.git
```

Si no está, el escenario corre igual pero no valida.

## 5. Limpiar

```sh
make down
```

Baja los contenedores y borra sus volúmenes. Cada escenario borra `output/` sola al arrancar.

### Atajos con `make`

Las opciones se pasan en `SCENARIO_ARGS`:

```sh
make scenario-leader
make scenario-catastrophe SCENARIO_ARGS="--kill-at 30 --clients 2"
make watch-ps
make watch-failures
make watch-abort
```
