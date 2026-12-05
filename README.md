# TP Wikimedia: cómo correr las demos

Cada demo levanta el sistema completo con Docker, corre un escenario de fallas y al final imprime un resumen.
Mientras corre, en otra terminal se puede abrir una **interfaz linda** para ver qué pasa.

Todo se corre desde la raíz del repo.

---

## 1. Dataset

Mover los archivos `.parquet` a `datasets/full/`:

```
datasets/full/enwiki_namespace_0_00001.parquet
datasets/full/frwiki_namespace_0_00001.parquet
...
```

## 2. Correr un escenario

El comando siempre tiene la misma forma: **primero el escenario** (obligatorio) y **después las opciones**:

```sh
./scripts/run_demo.sh <escenario> [opciones]
```

La primera vez hay que agregar `--build` para construir las imágenes:

```sh
./scripts/run_demo.sh chaos-random --build
```

### Escenarios

| Escenario | Qué muestra | Interfaz recomendada |
|---|---|---|
| `chaos-random` | Un Chaos Monkey mata nodos al azar todo el tiempo y los watchdogs los reviven | `watch_failures.sh` |
| `catastrophe` | Se matan ~43 nodos a la vez y el sistema se recupera solo | `watch_failures.sh` |
| `leader` | Se cae el watchdog líder dos veces y se ve la elección (Bully): 3 → 2 → 1 | `watch_failures.sh` |
| `client-drop` | Se cae un cliente a mitad de camino y su estado se borra en todas las etapas; los otros clientes no se ven afectados | `watch_abort.sh` |
| `duplication` | Se duplican mensajes a propósito en todas las etapas y los resultados siguen siendo correctos | `watch_ps.sh` |
| `all` | Corre los 5 escenarios uno tras otro y muestra PASS/FAIL | `watch_ps.sh` |

Qué muestra cada interfaz:

- **`watch_ps.sh`**: el estado de todos los contenedores, agrupados por tipo de nodo (gateway, parser, etc.), con un color por estado (corriendo, caído, reiniciándose, terminado) y cuál watchdog es el líder.
- **`watch_failures.sh`**: una línea por evento, en orden: qué nodo se cayó, cuándo el watchdog lo detecta y lo reinicia, cuándo vuelve, y las elecciones de líder entre watchdogs.
- **`watch_abort.sh`**: una tabla con los archivos de estado de cada cliente en cada etapa, y cómo se propaga la limpieza etapa por etapa cuando un cliente se cae.

Cómo abrirlas y qué significa cada color: [sección 3](#3-interfaces-en-vivo).

### Opciones

Sin opciones, cada escenario corre con 1 cliente, 3 réplicas por nodo y todos los parquets de `datasets/full/`.

**Qué datos se procesan y con cuántos clientes**

- `--subset N`: usa solo los primeros N parquets de `datasets/full/`. Sirve para que la demo sea más corta sin procesar el dataset entero. Ejemplo: `--subset 5`.
- `--clients N`: cantidad de clientes que mandan datos a la vez (default 1). Sin `--split`, cada cliente procesa **el dataset completo** por su cuenta. `client-drop` siempre usa al menos 3.
- `--split`: junto con `--clients`, reparte los parquets en partes iguales entre los clientes, así cada uno procesa una porción distinta. Ejemplo: `--clients 3 --split`.
- `--data RUTA`: usa otra carpeta de `datasets/` en lugar de `full`. La ruta es la de adentro del contenedor, por ejemplo `--data /data/otra_carpeta` (default `/data/full`).

**Tamaño del sistema**

- `--replicas N`: cuántas réplicas levanta de cada nodo (workers, routers y gateways). Default 3.
- `--partitions N`: en cuántas particiones se reparten Q3 y Q4. Default 2.

**Cómo se generan las fallas**

- `--kill-at SEG`: solo para `catastrophe`, a los cuántos segundos se matan todos los nodos. Default 60.
- `--interval DUR`: cada cuánto mata un nodo el Chaos Monkey, por ejemplo `500ms` o `2s`. Default `1s`.
- `--dup-rate X`: solo para `duplication`, qué proporción de mensajes se duplica (entre 0 y 1). Default 0.25.
- `--chaos-after`: en `catastrophe`, `leader`, `client-drop` y `duplication`, cuando termina la falla principal arranca además el Chaos Monkey.

**Otros**

- `--build`: reconstruye las imágenes de Docker. Hace falta la primera vez y después de cambiar código.
- `--mock-images`: usa una API de imágenes simulada en lugar de la API real de Wikimedia. Sirve si no hay internet. Sin esta opción ya se usa el mock solo si la API real falla.
- `--keep-up`: deja los contenedores corriendo al terminar, para poder inspeccionarlos (se bajan con `make down`).
- `--skip-checker`: no valida los resultados al final (ver la sección 4).

Ejemplos:

```sh
# Demo corta: 5 parquets, 2 clientes que se reparten los datos
./scripts/run_demo.sh chaos-random --subset 5 --clients 2 --split

# Catástrofe a los 30 s, con 3 clientes que procesan todo cada uno
./scripts/run_demo.sh catastrophe --kill-at 30 --clients 3

# Chaos Monkey más agresivo, sin internet
./scripts/run_demo.sh chaos-random --interval 500ms --mock-images

# Los 5 escenarios seguidos
./scripts/run_demo.sh all --subset 5
```

> **Ojo con datasets chicos:** `client-drop` mata al cliente a los 40 s y `catastrophe` hace la matanza a los 60 s.
> Si el dataset es chico y los clientes terminan antes, la falla ocurre con todo ya terminado.
> En ese caso conviene usar más parquets o bajar `--kill-at` (por ejemplo `--kill-at 15`).

## 3. Interfaces en vivo

Arrancar el escenario en una terminal y la interfaz en **otra terminal**, también desde la raíz del repo.
Las interfaces se cierran con `Ctrl+C`.

### `watch_ps.sh`: estado de todos los contenedores

```sh
./scripts/watch_ps.sh
```

Muestra los contenedores agrupados por tipo de nodo y quién es el watchdog líder.

| Etiqueta | Significado |
|---|---|
| `UP` (verde) | Corriendo y sano |
| `NEW` (cian) | Recién arrancado (menos de 15 s), por ejemplo después de que un watchdog lo revivió |
| `AWAIT` (azul) | Creado, esperando a sus dependencias |
| `INIT` (amarillo) | Arrancando o reiniciándose |
| `DOWN` (rojo) | Caído |
| `DONE` (cian) | Terminó bien (por ejemplo, un cliente que completó sus consultas) |
| `LDR` | Watchdog líder |

### `watch_failures.sh`: caídas y recuperaciones

```sh
./scripts/watch_failures.sh
```

Muestra una línea por evento, en orden:

| Evento | Significado |
|---|---|
| `CHAOS` (rojo) | El Chaos Monkey mató un contenedor |
| `SUSPECT` | Un nodo dejó de responder |
| `DOWN` (rojo) | El watchdog lo declara caído |
| `RESTART` (amarillo) | El watchdog lo reinicia |
| `UP` (verde) | El nodo volvió a responder |
| `ELECTION` (amarillo) / `LEADER` (cian) | Elección de watchdog líder y su resultado |

> **Importante:** `watch_failures.sh` busca los contenedores de los watchdogs y del Chaos Monkey **una sola vez, al arrancar**.
> - Hay que abrirlo **después** de que el escenario levantó los watchdogs (cuando aparece `[demo] starting watchdogs`). Si se abre antes, termina con `no chaos_monkey/watchdog containers found`.
> - Los eventos `CHAOS` solo aparecen si el Chaos Monkey ya estaba corriendo cuando se abrió la interfaz (en `chaos-random`, o con `--chaos-after` una vez que arrancó). Si se levantó después, hay que cerrar la interfaz y volver a abrirla.

### `watch_abort.sh`: limpieza del estado de los clientes

```sh
./scripts/watch_abort.sh
```

Pensada para `client-drop`. Arriba muestra una tabla de los archivos de estado de cada cliente en cada etapa.
Abajo muestra, etapa por etapa, cómo se propaga la limpieza:

| Etiqueta | Significado |
|---|---|
| `ABORT` (rojo) | El gateway detectó que el cliente se cayó y avisa al resto |
| `PROPAG` (amarillo) | La etapa reenvía el aviso a las etapas siguientes |
| `APPLIED` (magenta) | La etapa descartó el estado en memoria del cliente |
| `DELETED` (cian) | La etapa borró del disco los archivos del cliente caído |
| `EOF-DEL` (verde) | Cliente que terminó bien: sus archivos se borraron al final |

Opciones de `watch_ps.sh` y `watch_abort.sh`:

- `-i 0.5` refresca cada 0,5 s (el default es 1 s).
- `--once` muestra una sola foto y termina.

`watch_failures.sh` recibe opcionalmente desde cuándo leer los eventos, por ejemplo `./scripts/watch_failures.sh 5m` (el default es `2m`).

## 4. Resultados y validación

Cada cliente deja sus resultados en `output/client_N/` (`q1.csv` … `q5.csv` y `images/`).

Al final de cada escenario, `run_demo.sh` valida los resultados automáticamente con
[tp-wikimedia-checker](https://github.com/distrisss/tp-wikimedia-checker).

**El checker tiene que estar clonado en la raíz de este repo**, en la carpeta `tp-wikimedia-checker/`.
`run_demo.sh` lo busca solo en ese lugar: si está en otro lado, no lo encuentra y no valida.
Hay que clonarlo parado en la raíz del repo:

```sh
cd tp-wikimedia          # raíz de este repo
git clone https://github.com/distrisss/tp-wikimedia-checker.git
```

Tiene que quedar así:

```
tp-wikimedia/
├── scripts/
├── datasets/
├── output/
└── tp-wikimedia-checker/
```

Por cada cliente imprime una línea por query (`q1 OK`, ..., `q5 OK`). Si no está clonado, el paso se saltea y la demo corre igual.

Para correrlo a mano:

```sh
cd tp-wikimedia-checker
go run . -d ../datasets/full --check-images ../output
```

## 5. Limpiar

```sh
make down
```

Esto baja todos los contenedores y borra sus volúmenes.
Los archivos de `output/` los crean los contenedores como `root`; cada demo los borra sola al arrancar.
Para borrarlos a mano: `sudo rm -rf output/client_*`.

### Atajos con `make`

Todos los escenarios tienen un atajo con `make`. Las opciones se pasan en `DEMO_ARGS`:

```sh
make demo-leader
make demo-catastrophe DEMO_ARGS="--kill-at 30 --clients 2"
make watch-failures
make watch-ps
make watch-abort
```
