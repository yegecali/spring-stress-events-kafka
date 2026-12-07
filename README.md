# hello-app

Spring Boot (Java 11): motor de stress test de eventos sobre Kafka, al estilo
del Ultimate Thread Group de JMeter.

Contract-first con `src/main/resources/openapi/stress-test-api.yaml`, que
define `POST /test-plans` (crea un plan) y `GET /test-plans/{id}` (consulta
estado y métricas). Del contrato solo se generan los **modelos**
(`TestPlanRequest`, `ThreadGroup`, `RampStage`, `KafkaEvent`,
`TestPlanAccepted`, `TestPlanStatus`, `EventMetricsSnapshot`) en
`target/generated-sources/openapi` en cada build (`mvn generate-sources` o
`mvn package`); el controlador (`TestPlanController`) está escrito a mano.

Un `TestPlanScheduler` revisa Redis cada minuto, toma los planes pendientes
y los ejecuta de verdad contra Kafka (`TestPlanExecutor` → `ThreadGroupRunner`
→ `KafkaEventSender`), reportando métricas en vivo (enviados, exitosos,
fallidos, percentiles, eventos/segundo) por tipo de evento y un resumen
general — ver el diseño en
`docs/superpowers/specs/2026-12-07-stress-test-engine-design.md`.

## Cómo se arma un plan de prueba

Un `TestPlanRequest` tiene uno o varios `threadGroups`. Cada `ThreadGroup`
tiene:

- `events`: la **secuencia** de eventos que manda cada hilo, en orden, una y
  otra vez mientras la etapa esté activa. Cada evento define su propio
  `topic`, `eventName` (solo para métricas), `key` opcional y `payload`
  (string crudo — lo que se manda tal cual como body del mensaje).
- `stages`: una o varias `RampStage`, cada una es una fila del Ultimate
  Thread Group: `startThreads` (hilos que **esa fila** agrega), con qué
  demora empieza (`initialDelaySeconds`), qué tan rápido sube
  (`startupTimeSeconds`), cuánto se sostiene (`holdTimeSeconds`) y qué tan
  rápido baja (`shutdownTimeSeconds`).

Importante (igual que en JMeter): **cada fila de `stages` es independiente**
y suma sus hilos a los de las demás filas que estén activas al mismo tiempo.
El contrato no calcula nada por vos — si querés picos repetidos o una
escalera, vos encadenás las filas a mano usando `initialDelaySeconds`.

### `targetEventsPerSecond`: una tasa objetivo en vez de "tan rápido como se pueda"

Por default, cada hilo manda eventos **sin ninguna pausa** entre uno y el
siguiente — por eso, contra un Kafka local sin latencia real, pocos hilos
alcanzan para generar miles de eventos por segundo. Si en cambio querés
simular una tasa concreta (por ejemplo, para reproducir un patrón real de
tráfico que sube de a poco: 20 → 50 → 100 → 500 eventos/segundo), agregá
`targetEventsPerSecond` (opcional) a la `RampStage`.

Cuando se especifica, cada uno de los `startThreads` hilos de esa etapa
espera un delay fijo después de cada envío:

```
delay por hilo (ms) = startThreads * 1000 / targetEventsPerSecond
```

así que, entre todos, se acercan a esa tasa — es el mismo rol que cumple el
*Constant Throughput Timer* de JMeter, pero por etapa en vez de global. Sin
este campo, el comportamiento es el de siempre (sin pausas).

### `maxInstances`: cuántos pods pueden tomar el plan

Si corrés varias instancias de la aplicación contra el mismo Redis, por
default **todas** las que vean un plan pendiente lo ejecutan por completo
(se replica la carga, no se reparte). `maxInstances` (opcional) pone un
techo: como máximo esa cantidad de instancias lo ejecutan en total, el
resto lo ignora. No reparte los `startThreads` entre ellas — cada instancia
que entra dentro del cupo corre el plan completo igual que siempre.

El plan sigue visible como "pendiente" hasta que se llena el cupo, así que
una instancia que todavía no hizo su primer chequeo (poll cada 1 minuto)
puede sumarse en un chequeo propio posterior — no hace falta que todas
pasen exactamente al mismo tiempo para que se complete el cupo. El conteo
es acumulado durante toda la vida del plan, no "instancias corriendo en
simultáneo": si tenés menos instancias vivas que `maxInstances`, el plan
no necesariamente llega a correr en tantas como pediste.

Se implementa con un contador atómico en Redis (`INCR`) por plan, así que
el cupo se respeta sin importar cuántas instancias lo vean pendiente al
mismo tiempo ni en qué orden lo consulten.

---

## Ejemplo 1 — Carga constante

Un solo nivel de carga: sube, se sostiene un rato largo, baja.

```json
{
  "name": "Carga constante - alta de pedidos",
  "threadGroups": [
    {
      "name": "Alta de pedidos",
      "events": [
        {
          "eventName": "orden-creada",
          "topic": "orders.events",
          "key": "order-123",
          "payload": "{\"type\":\"ORDEN_CREADA\",\"orderId\":\"123\",\"amount\":99.9}"
        },
        {
          "eventName": "pago-confirmado",
          "topic": "orders.events",
          "key": "order-123",
          "payload": "{\"type\":\"PAGO_CONFIRMADO\",\"orderId\":\"123\",\"status\":\"OK\"}"
        }
      ],
      "stages": [
        {
          "startThreads": 100,
          "initialDelaySeconds": 0,
          "startupTimeSeconds": 30,
          "holdTimeSeconds": 600,
          "shutdownTimeSeconds": 30
        }
      ]
    }
  ]
}
```

100 hilos suben en 30s, se sostienen 10 minutos, bajan en 30s. Cada hilo
manda `orden-creada` y después `pago-confirmado`, repitiendo esa secuencia
mientras la etapa esté activa — **ambos eventos van al mismo tópico**
(`orders.events`) con tipos distintos, distinguidos por su propio
`eventName`/contenido de `payload`.

Así se ve la carga en el tiempo con esta `stage` (rampa suave, un trapecio):

```
carga
 100 |         ________________________
     |        /                        \
     |       /                          \
     |      /                            \
   0 |_____/______________________________\___
     0    30                            630  660   tiempo (s)
         (sube)        (se sostiene)      (baja)
```

### Variante "escalón" (línea recta, sin rampa)

Si en vez de eso querés que suba y baje de golpe —una línea recta plana,
sin pendiente visible—, poné `startupTimeSeconds` y `shutdownTimeSeconds`
en `0`:

```json
{
  "startThreads": 100,
  "initialDelaySeconds": 0,
  "startupTimeSeconds": 0,
  "holdTimeSeconds": 600,
  "shutdownTimeSeconds": 0
}
```

```
carga
 100 |________________________________
     |                                |
     |                                |
   0 |________________________________|___
     0                              600     tiempo (s)
       (escalón de subida)   (escalón de bajada)
```

Mismo `holdTimeSeconds`, pero sin diagonales: los 100 hilos arrancan
prácticamente todos a la vez en `t=0` y se detienen todos a la vez en
`t=600`. Es más agresivo para el sistema bajo prueba (no hay "calentamiento"
gradual), pero es la forma correcta de simular una carga realmente
constante y pareja desde el primer segundo.

---

## Ejemplo 2 — Picos (sube y baja, sube y baja)

Una carga base chica todo el tiempo, más picos puntuales que suben rápido,
se sostienen poco, y vuelven a bajar — repetidos varias veces.

```json
{
  "name": "Picos de trafico - notificaciones",
  "threadGroups": [
    {
      "name": "Notificaciones push",
      "events": [
        {
          "eventName": "notificacion-enviada",
          "topic": "notifications.events",
          "payload": "{\"type\":\"PUSH\",\"userId\":\"u-1\",\"template\":\"promo\"}"
        }
      ],
      "stages": [
        {
          "startThreads": 20,
          "initialDelaySeconds": 0,
          "startupTimeSeconds": 10,
          "holdTimeSeconds": 600,
          "shutdownTimeSeconds": 10
        },
        {
          "startThreads": 150,
          "initialDelaySeconds": 60,
          "startupTimeSeconds": 5,
          "holdTimeSeconds": 30,
          "shutdownTimeSeconds": 5
        },
        {
          "startThreads": 150,
          "initialDelaySeconds": 180,
          "startupTimeSeconds": 5,
          "holdTimeSeconds": 30,
          "shutdownTimeSeconds": 5
        },
        {
          "startThreads": 150,
          "initialDelaySeconds": 300,
          "startupTimeSeconds": 5,
          "holdTimeSeconds": 30,
          "shutdownTimeSeconds": 5
        }
      ]
    }
  ]
}
```

La primera fila es la carga base: 20 hilos constantes durante los 10
minutos. Las otras tres son picos de 150 hilos que arrancan en `t=60s`,
`t=180s` y `t=300s`, suben en 5s, se sostienen 30s y bajan en 5s — un
patrón de sierra (subida-bajada-subida-bajada) sobre la carga base.

```
carga (total de hilos activos)
 170 |      __          __          __
     |     /  \        /  \        /  \
     |    /    \      /    \      /    \
  20 |___/      \____/      \____/      \____
     0   60  100    180  220    300  340     610   tiempo (s)
         (pico 1)       (pico 2)       (pico 3)
```

Entre picos la carga vuelve exactamente a los 20 hilos base (la fila base
sigue activa todo el tiempo; los picos solo se suman y después se restan).

---

## Ejemplo 3 — Rampa escalonada (encontrar el punto de quiebre)

Sube de a escalones, sin bajar entre medio, hasta el final. Útil para ver
en qué nivel de carga el sistema empieza a degradarse.

```json
{
  "name": "Escalera - busqueda de limite",
  "threadGroups": [
    {
      "name": "Consulta de stock",
      "events": [
        {
          "eventName": "consulta-stock",
          "topic": "inventory.events",
          "payload": "{\"type\":\"CONSULTA_STOCK\",\"sku\":\"SKU-1\"}"
        }
      ],
      "stages": [
        {
          "startThreads": 50,
          "initialDelaySeconds": 0,
          "startupTimeSeconds": 10,
          "holdTimeSeconds": 380,
          "shutdownTimeSeconds": 30
        },
        {
          "startThreads": 50,
          "initialDelaySeconds": 130,
          "startupTimeSeconds": 10,
          "holdTimeSeconds": 250,
          "shutdownTimeSeconds": 30
        },
        {
          "startThreads": 50,
          "initialDelaySeconds": 260,
          "startupTimeSeconds": 10,
          "holdTimeSeconds": 120,
          "shutdownTimeSeconds": 30
        }
      ]
    }
  ]
}
```

Escalón 1: 50 hilos (`t=10` a `t=390`). Escalón 2: se agregan 50 más
(total 100) desde `t=140`. Escalón 3: se agregan otros 50 (total 150) desde
`t=270`. Las tres filas terminan su `holdTimeSeconds` en el mismo instante
(`t=390`) y bajan juntas con el mismo `shutdownTimeSeconds=30`, para que la
bajada final sea una sola rampa prolija y no un corte abrupto.

```
carga (total de hilos activos)
 150 |                        _________
     |                       /         \
 100 |              ________/           \
     |             /                     \
  50 |     _______/                       \
     |    /                                \
   0 |___/_____________________________________\__
     0   10  130 140   260 270        390      420   tiempo (s)
```

> Ojo: si la fila 1 tuviera `shutdownTimeSeconds: 0` y su `holdTimeSeconds`
> terminara justo cuando arranca la fila 2 (como en una versión anterior de
> este ejemplo), la carga caería a 0 por un instante entre escalones en vez
> de sumarse — por eso cada fila sostiene (`hold`) hasta el mismo final y
> todas bajan juntas.

---

## Ejemplo 4 — Varios tipos de evento sobre el mismo tópico, en varios thread groups

Dos thread groups corriendo en paralelo, cada uno con su propia secuencia de
eventos, pero todos apuntando al mismo tópico:

```json
{
  "name": "Prueba combinada - checkout",
  "threadGroups": [
    {
      "name": "Flujo feliz",
      "events": [
        { "eventName": "orden-creada", "topic": "checkout.events", "payload": "{\"type\":\"ORDEN_CREADA\"}" },
        { "eventName": "pago-confirmado", "topic": "checkout.events", "payload": "{\"type\":\"PAGO_CONFIRMADO\"}" },
        { "eventName": "orden-despachada", "topic": "checkout.events", "payload": "{\"type\":\"ORDEN_DESPACHADA\"}" }
      ],
      "stages": [
        { "startThreads": 80, "initialDelaySeconds": 0, "startupTimeSeconds": 20, "holdTimeSeconds": 300, "shutdownTimeSeconds": 20 }
      ]
    },
    {
      "name": "Flujo con cancelacion",
      "events": [
        { "eventName": "orden-creada", "topic": "checkout.events", "payload": "{\"type\":\"ORDEN_CREADA\"}" },
        { "eventName": "orden-cancelada", "topic": "checkout.events", "payload": "{\"type\":\"ORDEN_CANCELADA\"}" }
      ],
      "stages": [
        { "startThreads": 20, "initialDelaySeconds": 0, "startupTimeSeconds": 20, "holdTimeSeconds": 300, "shutdownTimeSeconds": 20 }
      ]
    }
  ]
}
```

Los dos thread groups mandan al mismo `checkout.events`, pero con
secuencias y tipos de evento distintos — así el tópico recibe una mezcla
realista de `ORDEN_CREADA`, `PAGO_CONFIRMADO`, `ORDEN_DESPACHADA` y
`ORDEN_CANCELADA` simultáneamente.

Cada thread group tiene su propia rampa (misma forma, distinta altura), y
corren al mismo tiempo — no se suman en una sola métrica, pero conviene
pensarlos superpuestos en el tiempo:

```
carga (hilos por thread group)
  80 |      ______________________________
     |     /    "Flujo feliz"              \
     |    /                                 \
  20 |   /   ______________________________  \
     |  /   /  "Flujo con cancelacion"      \  \
   0 |_/___/__________________________________\__\___
     0 20                                  300  320  340  tiempo (s)
```

---

## Ejemplo 5 — Rampa de tasa objetivo (20 → 50 → 100 → 500 eventos/segundo)

En vez de ir subiendo la cantidad de hilos (como en la escalera del
Ejemplo 3), esta rampa deja el número de hilos fijo (`startThreads: 5` en
las cuatro etapas) y sube la **tasa objetivo**. Cada etapa dura 15s,
arrancan una después de la otra (`initialDelaySeconds` en múltiplos de 15)
y cortan de golpe para que la próxima empiece limpia.

Con 5 hilos fijos, así se traduce cada tasa objetivo al delay que cada
hilo espera entre envíos:

| `targetEventsPerSecond` | delay por hilo (`5 * 1000 / tasa`) | eventos/seg por hilo |
|---:|---:|---:|
| 20  | 250 ms | 4   |
| 50  | 100 ms | 10  |
| 100 | 50 ms  | 20  |
| 500 | 10 ms  | 100 |

```json
{
  "name": "Rampa de tasa - 20 a 500 eps",
  "threadGroups": [
    {
      "name": "Trafico creciente",
      "events": [
        { "eventName": "orden-creada", "topic": "orders.events", "payload": "{\"type\":\"ORDEN_CREADA\"}" }
      ],
      "stages": [
        { "startThreads": 5, "initialDelaySeconds": 0,  "startupTimeSeconds": 0, "holdTimeSeconds": 15, "shutdownTimeSeconds": 0, "targetEventsPerSecond": 20 },
        { "startThreads": 5, "initialDelaySeconds": 15, "startupTimeSeconds": 0, "holdTimeSeconds": 15, "shutdownTimeSeconds": 0, "targetEventsPerSecond": 50 },
        { "startThreads": 5, "initialDelaySeconds": 30, "startupTimeSeconds": 0, "holdTimeSeconds": 15, "shutdownTimeSeconds": 0, "targetEventsPerSecond": 100 },
        { "startThreads": 5, "initialDelaySeconds": 45, "startupTimeSeconds": 0, "holdTimeSeconds": 15, "shutdownTimeSeconds": 0, "targetEventsPerSecond": 500 }
      ]
    }
  ]
}
```

```
tasa (eventos/seg)
 500 |                                        ____
     |                                       |
 100 |                          ____         |
     |                         |             |
  50 |            ____         |             |
     |           |             |             |
  20 |____       |             |             |
     |    |      |             |             |
   0 |____|______|_____________|_____________|___
     0   15     15-30         30-45         45-60   tiempo (s)
```

Cada etapa usa hilos **nuevos** (no son los mismos 5 hilos "acelerando" en
vivo) — como no se solapan (cada una corta justo cuando arranca la
siguiente), el efecto es el mismo que una única rampa de tasa creciente.
Si quisieras una quinta tasa más, agregás otra fila con
`initialDelaySeconds: 60` y así.

---

## ¿Esta request alcanza y sobra?

Para los tres escenarios que pediste (constante, picos repetidos, y
escalonada) y para mandar varios tipos de evento al mismo tópico, **sí, el
contrato actual ya lo cubre** — `stages` como filas independientes de
Ultimate Thread Group te da cualquier forma de carga en el tiempo, y
`events` como secuencia por thread group ya permite mezclar tipos de evento
libremente (mismo tópico o no).

Cosas que **hoy no cubre** y vale la pena tener en cuenta para cuando se
implemente la ejecución real (no son errores, son decisiones que todavía no
se tomaron):

- **Sin pausa entre eventos de la secuencia**: un hilo manda los eventos de
  `events` uno detrás del otro, sin tiempo de espera configurable entre
  ellos (ej. "esperar 2s entre `orden-creada` y `pago-confirmado`").
- **Sin mezcla probabilística**: `events` es una secuencia fija en orden,
  no un sorteo (ej. "70% de las veces manda el evento A, 30% el B"). Si
  necesitás eso, hoy la única forma es modelarlo como varios thread groups
  separados (como en el ejemplo 4).
- **Sin control por cantidad de iteraciones**: la duración de la carga es
  siempre por tiempo (`holdTimeSeconds`), no hay opción de "repetir la
  secuencia N veces y parar".
- **`key` es siempre un valor estático** por evento — no hay forma de
  decirle "generá una key distinta por iteración/hilo" desde el contrato.

Si alguno de estos te importa para los escenarios que tenés en mente,
decime cuál y ajustamos el contrato antes de seguir.
