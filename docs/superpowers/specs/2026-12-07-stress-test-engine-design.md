# Diseño: Motor de ejecución del stress tester de eventos sobre Kafka (single-pod)

Fecha: 2026-12-07

## Intención y por qué

Ya existe el contrato OpenAPI de `POST /test-plans` (`stress-test-api.yaml`),
que define cómo se configura un plan de prueba (uno o varios `ThreadGroup`,
cada uno con una secuencia de eventos Kafka y sus etapas de rampa, al estilo
Ultimate Thread Group de JMeter). Hasta ahora solo existían los modelos
generados del contrato, sin lógica real.

Este diseño cubre el motor que efectivamente ejecuta esos planes: recibe la
petición, persiste la configuración en Redis, un scheduler cada 1 minuto
detecta planes pendientes y los ejecuta en el propio proceso (un solo pod,
sin coordinación entre réplicas todavía), deja visible mientras corre que
está "en proceso" (con el hostname que lo tomó), genera la carga real contra
Kafka siguiendo las etapas de rampa configuradas, y al terminar entrega
métricas por cada tipo de evento (enviados, exitosos, fallidos, percentiles,
eventos por segundo) más un resumen general del plan completo.

## Goals

- Persistir cada `TestPlanRequest` recibido en Redis con estado `PENDING`.
- Un scheduler (`@Scheduled`, cada 60s) revisa Redis, toma los planes
  `PENDING`, los marca `IN_PROGRESS` junto con el hostname del pod que los
  ejecuta, y dispara su ejecución sin bloquear el próprio ciclo del
  scheduler.
- Varios test plans pueden ejecutarse en paralelo dentro del mismo pod (no
  hay lock exclusivo que limite a una sola prueba activa).
- Cada `ThreadGroup` ejecuta sus `RampStage` reales con hilos de plataforma,
  mandando la secuencia de `events[]` a Kafka en el orden configurado,
  repitiendo esa secuencia mientras la etapa siga activa.
- Mientras una prueba corre, su estado en Redis se actualiza en cada tick
  del scheduler (mismo intervalo de 1 minuto) para reflejar que sigue
  "en proceso", con contadores parciales por evento.
- Al terminar todas las etapas de todos los thread groups del plan, se
  marca `COMPLETED` y se calculan métricas finales por `eventName`:
  cantidad enviada, exitosos, fallidos, percentiles (p50/p90/p95/p99), min,
  max, promedio, y throughput (eventos/segundo).
- Se expone un resumen general (`summary`) del plan completo: totales
  agregados de todos los eventos de todos los thread groups.
- Se agrega un endpoint de consulta (`GET /test-plans/{id}`) para ver el
  estado actual y, cuando termina, las métricas completas.

## Non-goals

- Coordinación/reparto de carga entre múltiples pods (si más adelante se
  despliega con réplicas en Kubernetes, es una iteración siguiente).
- Cancelación o parada manual de una prueba en curso.
- Historial persistente más allá de lo que Redis retiene (sin base de
  datos de pruebas pasadas).
- Templating dinámico del payload — se manda tal cual, como ya definía el
  contrato.

## Anti-goals

- Que una prueba larga bloquee los hilos del servidor web (Tomcat): la
  ejecución corre siempre en executors separados, nunca en el hilo de la
  petición HTTP que crea el plan.
- Que un fallo de envío a Kafka frene la prueba: se cuenta como fallido en
  las métricas y la ejecución sigue.

## Constraints

- Java 11 / Spring Boot 2.7.x (heredado del proyecto actual): no hay
  virtual threads, la concurrencia se maneja con `ExecutorService` real.
- Redis ya disponible; se agrega `spring-boot-starter-data-redis`.
- Se agrega `spring-kafka` como dependencia nueva (hoy el proyecto no tiene
  ningún cliente de Kafka).
- Para desarrollo local se agrega un `docker-compose.yml` con Kafka (modo
  KRaft, sin Zookeeper) y Redis, ambos sin auth, escuchando en localhost.
  `application.properties` apunta por default a esos mismos puertos
  locales. No hay todavía nada para un cluster real/Event Hub — queda
  para cuando se necesite desplegar.
- Métricas de latencia con HdrHistogram, en memoria, por proceso — como es
  un solo pod no hace falta fusionar histogramas entre pods (eso quedaría
  para cuando se aborde multi-pod).

## Riesgo aceptado (documentado, no resuelto en este corte)

Si el proceso se reinicia o se cae mientras una prueba está `IN_PROGRESS`,
esa entrada queda huérfana en Redis (nadie la vuelve a tomar ni la marca
como fallida). Resolver esto con un watchdog/TTL es exactamente el tipo de
problema que main el diseño multi-pod anterior sí abordaba; se deja fuera
a propósito en esta versión de un solo pod, documentado para no
sorprender más adelante.

## Approaches

**Persistencia / modelo de estado en Redis:**
- *Elegido:* `RedisTemplate<String, String>` guardando el `TestPlanRequest`
  serializado a JSON bajo la key `testplan:{id}:config`, un hash
  `testplan:{id}:status` con los campos `status`, `hostname`, `startedAt`,
  `finishedAt`, y las métricas (parciales o finales) en
  `testplan:{id}:metrics` (JSON).
- *Alternativa descartada:* Redis Streams / colas dedicadas — innecesario
  con un solo pod, no hay competencia entre consumidores por el trabajo.

**Detección de trabajo pendiente:**
- *Elegido:* `@Scheduled(fixedRate = 60000)` que escanea las keys
  `testplan:*:status` buscando `status=PENDING`; por cada una la marca
  `IN_PROGRESS` + hostname (`InetAddress.getLocalHost().getHostName()`) y
  lanza su ejecución en un hilo separado, sin bloquear el resto del tick.
- *Alternativa descartada:* colas externas (RabbitMQ, Spring Cloud Task) —
  agregan infraestructura no pedida para esta escala.

**Concurrencia de ejecución — las `RampStage` de un `ThreadGroup` corren
independientes entre sí, no una después de otra:**
- *Elegido:* al arrancar un `ThreadGroup`, se lanzan **todas** sus
  `RampStage` al mismo tiempo, cada una en su propio `Runnable`: cada fila
  espera su propio `initialDelaySeconds` (contado desde que arranca el
  `ThreadGroup`, no desde que termina la fila anterior), lanza sus
  `startThreads` hilos con una rampa de subida lineal durante
  `startupTimeSeconds`, los sostiene `holdTimeSeconds`, y los baja durante
  `shutdownTimeSeconds`. Es el mismo comportamiento que el Ultimate Thread
  Group de JMeter y es el que ya asumen los ejemplos del README (la carga
  total en un instante es la suma de lo que aporta cada fila activa en ese
  momento — así es como se logran los picos del Ejemplo 2 y la escalera
  del Ejemplo 3).
- `maxThreadsPerThreadGroup` (default 200) es un límite **por fila**, no
  sobre la suma de filas simultáneas — más simple de validar, y alcanza
  para la primera versión; si varias filas solapadas superan el límite en
  conjunto no se corta, solo se documenta como límite conocido.
- *Alternativa descartada:* encadenar las filas (la fila 2 espera a que
  termine la 1) — no reproduce los escenarios de picos/escalera ya
  documentados en el README, que dependen de que las filas se sumen.

**Envío a Kafka:**
- *Elegido:* un único `KafkaTemplate` compartido por toda la app, envío
  asíncrono con callback para medir la latencia real hasta el ACK.
- *Alternativa descartada:* un productor por hilo — demasiadas conexiones
  con cientos de hilos concurrentes.

**Métricas y percentiles:**
- *Elegido:* un histograma HdrHistogram por `eventName` (no por thread
  group), actualizado en cada callback de envío (éxito con latencia, o
  fallo incrementando un contador aparte). En cada tick del scheduler se
  vuelca a Redis un snapshot con los valores calculados hasta ese momento.
- *Alternativa descartada:* calcular todo solo al final — no cumple con
  poder ver que la prueba "sigue activamente mandando carga" mientras
  corre.
- `eventsPerSecond` se calcula como **throughput acumulado**: eventos
  enviados de ese `eventName` hasta el momento, dividido por los segundos
  transcurridos desde que arrancó el plan. Es el número más simple de
  mantener (no necesita ventanas móviles ni estado extra) y es consistente
  entre el snapshot parcial (cada minuto) y el final.

## Contrato: cambios sobre `stress-test-api.yaml`

- `POST /test-plans` pasa a tener lógica real detrás (hoy solo generaba el
  modelo): persiste en Redis con estado `PENDING` y devuelve
  `TestPlanAccepted` (`id`, `status: PENDING`) — sin cambios en su forma.
- Nuevo `GET /test-plans/{id}`, que devuelve un `TestPlanStatus`:
  - `id`, `status` (`PENDING` | `IN_PROGRESS` | `COMPLETED`), `hostname`
    (una vez tomada), `startedAt`, `finishedAt`.
  - `metrics` (presente desde que arranca, se va completando): por cada
    `eventName` visto hasta el momento — `sent`, `successful`, `failed`,
    `p50Millis`, `p90Millis`, `p95Millis`, `p99Millis`, `minMillis`,
    `maxMillis`, `eventsPerSecond`.
  - `summary`: mismos campos que una entrada de `metrics` pero agregados
    sobre todos los eventos del plan completo.

## Lo que decide el builder

- Nombres exactos de las keys de Redis y si conviene o no un TTL sobre
  planes ya `COMPLETED`.
- División interna de clases (`TestPlanExecutor`, `ThreadGroupRunner`,
  `KafkaEventSender`, etc.) mientras respeten el comportamiento descrito
  arriba.
- Cómo se serializa el snapshot de HdrHistogram al volcarlo a Redis (los
  valores ya calculados en JSON, no el histograma binario — no hace falta
  fusionar entre pods en esta versión).
- Formato exacto de `id` del plan (UUID aleatorio es razonable).
