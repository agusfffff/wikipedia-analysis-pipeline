# Watchdog M4 — Reparto dinámico de la supervisión

**Fecha:** 2026-11-25
**Estado:** pendiente de revisión
**Spec base:** `2026-11-23-watchdog-cluster-design.md` · **Depende de:** M1, M2, M3
**Nota:** este milestone **supersede** la partición fija del spec base (sección 3) y elimina la limitación "slice huérfana" (sección 10). Al cerrarse, actualizar el spec base.

## 1. Contexto

Hasta M3, la slice de cada watchdog es fija (`WD_NODES`). Si un watchdog cae, sus nodos quedan sin supervisión mientras M2 lo levanta. Este milestone hace que los watchdogs **vivos repartan dinámicamente los nodos** del caído, y que al volver se restaure el reparto original.

## 2. Alcance

**Dentro:**
- Lista completa de nodos conocida por todos los watchdogs (`WD_NODES` pasa a ser la lista total, igual en los 3).
- Asignación determinística calculada localmente por cada watchdog a partir de su vista de peers vivos (heartbeats de M1).
- Restauración del reparto al volver un watchdog, con período de estabilización.
- Logs del reparto.

**Fuera:** monitoreo de rabbitmq/client/chaos_monkey; re-partición por carga (solo por cantidad).

## 3. Diseño

### 3.1 Asignación determinística

- `WD_NODES` = lista ordenada completa de nodos (`host:puerto`), idéntica en los 3 watchdogs.
- Vista de vivos: cada watchdog conoce qué peers responden heartbeats (M1) y en qué estado están.
- Función de asignación: sea `A` = lista ordenada por `WD_ID` de los watchdogs considerados activos (incluido uno mismo), y `nodes` la lista ordenada completa; el nodo `nodes[i]` es supervisado por `A[i mod |A|]`.
- Con los 3 vivos: cada uno supervisa cada tercer nodo de la lista (reparto equitativo determinístico). Con uno caído: los nodos del caído se reparten entre los dos restantes en la siguiente ronda de asignación. Sin mensajes de coordinación: **el cálculo es local y converge solo**.
- Duplicación transitoria: mientras dos watchdogs tienen vistas distintas de `A` (ventana de ~1–2 rondas de heartbeats), un nodo puede ser pineado por dos o por ninguno brevemente. Es inofensivo: los pongs son baratos, la acción correctiva solo la ejecuta el líder (que verifica antes de actuar), y el estado converge.

### 3.2 Estabilización al volver un watchdog

- Un watchdog que regresa de un restart entra en modo observador (`WD_REJOIN_OBSERVER_PERIOD`, M1) **y además queda excluido de `A`** durante ese período: los demás no le asignan nodos todavía.
- Al vencer el período y seguir respondiendo heartbeats, entra a `A` y el reparto vuelve al esquema de 3 vivos.
- Esto evita flapping de asignaciones por reinicios repetidos: un watchdog que cae y vuelve en ráfaga no hace bailar el reparto.

### 3.3 Interacción con la acción correctiva

- Sin cambios en el flujo de M3: el detector reporta al líder, el líder verifica y actúa.
- El líder puede estar supervisando nodos que antes no eran suyos: la verificación usa la lista global de nodos, así que no hay ambigüedad.
- Coalescing y cooldown son por `node_id` (no por slice), así que un reparto no resetea estados.

### 3.4 Configuración (agrega a M3)

| Variable | Default | Gobierna |
|---|---|---|
| `WD_NODES` | requerida | **Lista completa y ordenada** de nodos (misma en los 3 watchdogs). Reemplaza a la slice de M3. |
| `WD_REBALANCE_STABILIZE` | `10s` | Tiempo extra de exclusión de `A` tras vencer el observador, antes de recibir asignaciones (default = `WD_REJOIN_OBSERVER_PERIOD`; configurable independientemente). |

### 3.5 Logging (agrega a M3)

| Evento | Campos | Cuándo |
|---|---|---|
| `WD_VIEW_CHANGED` | alive_ids, down_ids | cambia el conjunto de vivos |
| `WD_ASSIGNMENT` | (debug) node_id, assigned_to | recalculo de asignación |
| `WD_SLICE_TAKEN` | node_ids, from_id | se absorben nodos de un watchdog caído |
| `WD_SLICE_RELEASED` | node_ids, to_id | se devuelven al volver |
| `WD_WATCHDOG_EXCLUDED` | id, reason (observer / stabilize / down) | un watchdog sale de `A` |

## 4. Testing

- **Unitarios:** función de asignación pura (3 vivos → partición equitativa; 1 caído → reparto entre 2; 2 caídos → el sobreviviente toma todo; vuelta → restauración); convergencia con vistas temporales distintas; exclusión por observador/estabilización.
- **Integración manual:**
  1. Matar un watchdog no líder → en ~2 rondas de heartbeats, `WD_SLICE_TAKEN` en los otros dos y sus nodos siguen siendo supervisados (visible: un nodo de la slice huérfana se cae y aun así se revive).
  2. Volver el watchdog → observador + estabilización, `WD_SLICE_RELEASED`, reparto original restaurado.
  3. Matar al líder y a otro watchdog casi simultáneamente → el sobreviviente asume liderazgo y supervisa todo.

## 5. Criterios de aceptación

- La caída de un watchdog no deja nodos sin supervisión por más de ~2 rondas de heartbeats.
- No hay acciones correctivas duplicadas durante transiciones de reparto (solo el líder actúa).
- El reparto vuelve al esquema de 3 vivos sin flapping tras resurrecciones repetidas.
- `go test -race ./...` verde.
