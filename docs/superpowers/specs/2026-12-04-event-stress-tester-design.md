# Diseño: Stress tester de eventos sobre Kafka/Event Hub ("JMeter para eventos")

Fecha: 2026-12-04

## Intención y por qué

El usuario necesita reemplazar un plan de JMeter (Ultimate Thread Group +
Aggregate Report, ver capturas adjuntas en la conversación de origen) por una
aplicación Java/Spring propia que genere carga de eventos contra un tópico de
Kafka — en producción, el endpoint Kafka-compatible de Azure Event Hub —, se
despliega como varias réplicas (pods) en Kubernetes, y debe poder correr la
misma prueba repartida/duplicada entre esas réplicas sin pisarse entre sí.

JMeter ya resuelve esto para HTTP; aquí se necesita el equivalente para
"mandar eventos JSON a un tópico", controlado por API REST en lugar de una UI
de escritorio, y coordinado entre pods en lugar de correr en un solo proceso.

## Goals

- Replicar el modelo de rampas de Ultimate Thread Group (múltiples etapas de
  usuarios concurrentes con delay inicial, rampa de subida, sostenimiento y
  rampa de bajada) por grupo de hilos.
- Cada grupo manda un evento (nombre + payload JSON estático) repetidamente
  mientras dure su etapa.
- Reporte agregado por nombre de evento, con el mismo contenido que el
  Aggregate Report de JMeter (muestras, promedio, mediana, p90/p95/p99, min,
  max, % error, throughput), disponible en vivo y al finalizar.
- Correr en N pods sin coordinación manual: solo una prueba activa a la vez
  en todo el clúster, con límite configurable de cuántos pods pueden tomarla,
  visibilidad de qué pods la tomaron y su estado.
- Control remoto vía API: iniciar, consultar, cancelar (ordenado) y forzar
  detención.
- Transparencia: poder ver el contenido crudo de lo persistido en Redis para
  esa prueba.

## Non-goals

- Historial de pruebas pasadas (se pidió explícitamente no incluirlo).
- Reparto de la carga configurada entre pods — cada pod corre el plan
  **completo** de forma independiente (decisión explícita del usuario); el
  número de pods multiplica la carga total, no la divide.
- Templating/generación dinámica de datos en el payload — el JSON se manda
  tal cual se configuró.
- Acción configurable tipo "Action to be taken after a Sampler error" de
  JMeter — un fallo de envío **nunca** detiene nada, solo se registra en las
  métricas.

## Anti-goals

- Que agregar un pod nuevo cambie el comportamiento de los que ya estaban
  corriendo (cada pod es independiente una vez que se une).
- Que un pod caído dañe el reporte de forma silenciosa — debe quedar marcado
  explícitamente (`reportComplete: false`).
- Que el sistema quede bloqueado para siempre si algo falla a mitad de
  prueba (de ahí el watchdog de liberación del lock).

## Constraints

- **Java 11 / Spring Boot 2.7.x** (última línea de Boot compatible con
  Java 11; Spring Boot 3 exige Java 17+). Esto implica que **no hay Virtual
  Threads** (llegaron en Java 21): la concurrencia se maneja con hilos de
  plataforma reales.
- Debe poder correr en local contra un Kafka levantado con `docker-compose`
  (KRaft, sin Zookeeper) y en producción contra Event Hub vía su endpoint
  Kafka (`SASL_SSL`, `SASL_PLAIN` con la connection string como password).
- Coordinación entre pods vía Redis (ya disponible en el entorno del
  usuario).
- Las credenciales de Kafka/Event Hub viven en la configuración de Spring
  (`application.yml` / variables de entorno), nunca en el `TestPlan` que
  manda el cliente ni en lo que expone `/storage`.

## Approaches considerados

**Concurrencia por hilo:**
- *Elegido:* un hilo de plataforma real por "usuario virtual" (como hace
  JMeter mismo), agrupados en un `ExecutorService` por pod, con un límite de
  seguridad `maxThreadsPerPod` (default 200 — bajado de la propuesta inicial
  de 500 tras la revisión, ver más abajo por qué).
- Alternativa descartada: `ScheduledExecutorService` con tasa fija por
  grupo — más liviano, pero pierde la semántica de "N usuarios concurrentes"
  que es el punto central de replicar JMeter.

**Envío a Kafka:**
- *Elegido:* **un único `KafkaProducer` compartido por pod** (vía
  `KafkaTemplate`), con envío asíncrono y callback para medir la latencia
  real hasta el ACK. Los hilos de usuario solo generan la carga lógica
  (cuándo mandar) y comparten ese productor.
- Alternativa descartada: un `KafkaProducer` por hilo — con miles de hilos
  satura conexiones y memoria, y termina midiendo el generador de carga en
  vez de Event Hub (riesgo señalado explícitamente en la revisión de Codex).

**Percentiles distribuidos:**
- *Elegido:* cada pod mantiene un `HDRHistogram` en memoria por label,
  publica un snapshot serializado a Redis cada cierto intervalo (no por
  cada envío), y el `GET` fusiona los histogramas de todos los pods antes
  de calcular percentiles. Fusionar histogramas es correcto; promediar
  percentiles entre pods no lo es.
- Alternativa descartada: guardar solo sumas/min/max en Redis — no permite
  calcular percentiles reales, solo promedios.

**Coordinación de "solo una prueba activa" + descubrimiento de pods:**
- *Elegido:* lock atómico vía script Lua que crea `active` + `config` +
  `meta` en una sola operación (evita el estado fantasma de un lock creado
  sin su configuración), más un watchdog de liberación si todos los pods
  pierden el heartbeat. Cada pod no-iniciador descubre la prueba vía
  polling periódico y se une con un script Lua que valida cupo
  (`HLEN < maxPods`) y registra atómicamente.
- Alternativa descartada: usar solo `SET NX` sin agrupar la creación del
  resto del estado — deja ventanas donde un crash a mitad de la operación
  corrompe el estado compartido (señalado en la revisión de Codex).

## Decisiones (ajustadas tras la revisión de Codex)

1. **Lock + estado inicial atómicos:** un script Lua hace, en una sola
   operación: `SET stress:test:active {id} NX`, y si tuvo éxito, escribe
   `config`, `meta` (`status=RUNNING`) y registra al pod iniciador en
   `pods`. Si cualquier paso fallara a mitad, el script entero no aplica
   nada (atomicidad de Lua en Redis).

2. **Watchdog de liberación:** cada pod, en su ciclo de heartbeat, revisa si
   **todos** los pods registrados en `pods` llevan más de
   `podTimeoutSec × 3` (default 45s con heartbeat cada 15s) sin actualizar
   su `lastHeartbeatAt`. Si es así, cualquier pod que lo detecte marca
   `meta.status = FAILED`, deja de reintentar, y borra `stress:test:active`
   para liberar el clúster. Esto es best-effort (varios pods pueden
   detectarlo a la vez; el primero en escribir gana, los demás no-op).

3. **Envíos a Kafka:** un `KafkaTemplate` por pod (un solo `KafkaProducer`
   subyacente), compartido por todos los hilos de usuario de ese pod. Cada
   envío es asíncrono (`ListenableFuture`/callback); la latencia medida es
   desde que el hilo pide el envío hasta que llega el ACK (o el error). Un
   fallo de envío (excepción, timeout, nack) solo incrementa el contador de
   error del label correspondiente — nunca detiene el hilo, el grupo, ni la
   prueba.

4. **Métricas y percentiles:** acumulador en memoria por pod y por label
   (`samples, errors, sumLatencyMs, minMs, maxMs, sumBytes` +
   `HDRHistogram`). Cada `metricsFlushIntervalSec` (default 5s) se vuelcan
   los contadores crudos a Redis (`HINCRBY`) y se sobrescribe el snapshot
   serializado del histograma. El `GET` fusiona los histogramas de todos los
   pods vivos para los percentiles y suma los contadores crudos para el
   resto.

5. **Límite de hilos:** `maxThreadsPerPod` (default 200, antes se había
   propuesto 500 — se baja el default por el riesgo de saturación de
   conexiones/memoria que señaló la revisión; el usuario puede subirlo
   explícitamente si su Kafka/Event Hub lo soporta). Si el total de hilos
   simultáneos pedido por el `schedule` de un pod superara el límite, los
   hilos excedentes no se crean y se registra un warning visible en el
   reporte (`warnings: []` en el `GET`).

6. **`reportComplete`:** el `GET /api/tests/{testId}` incluye
   `"reportComplete": boolean` — `false` si algún pod aparece como
   `DISCONNECTED` en el momento de generar el reporte, para que quien lo lea
   sepa que el total puede estar subestimado.

7. **Configuración del productor expuesta:** el `TestPlan` acepta un bloque
   opcional `kafkaProducer` con `acks`, `lingerMs`, `batchSize`,
   `compressionType`, `requestTimeoutMs`, `retries`; si se omite, se usan
   los defaults de Spring Kafka. Esto es configuración por prueba, separada
   de las credenciales de conexión (que son de la app, no de la prueba).

8. **Validaciones de entrada:** límite de tamaño de `payload` (default
   1 MiB, configurable por si Event Hub tiene un límite menor en el tier
   contratado), máximo de `groups` y de filas de `schedule` por grupo
   (defaults altos pero finitos, p. ej. 50 y 20), y `event.name` restringido
   a `[a-zA-Z0-9_\-]+`.

9. **Limpieza:** al llegar a un estado terminal (`COMPLETED`, `STOPPED`,
   `FORCE_STOPPED`, `FAILED`), se aplica `EXPIRE` (default 1h) a **todas**
   las keys de esa prueba, incluyendo las de métricas e histogramas por pod
   (se itera sobre el hash `pods` para construir los nombres exactos, no se
   usa `SCAN` en caliente).

## Patrón de envío por hilo (sin pacing)

Cada hilo de usuario, dentro de su ventana `holdLoadFor`, manda el evento en
loop **sin esperar entre envíos ni think-time** — igual que un sampler de
JMeter sin Timer configurado: a la velocidad máxima que el `KafkaProducer`
compartido del pod pueda sostener. El `TestPlan` **no** tiene ningún campo
de pacing/tasa objetivo por diseño: el control de carga es exclusivamente
el número de hilos concurrentes (`startThreadsCount`), tal como en Ultimate
Thread Group. Si en el futuro se necesitara una tasa fija (eventos/seg por
hilo), sería un campo opcional nuevo (`thinkTimeMs`) — fuera de alcance de
esta versión.

## Partición / key de Kafka

Por defecto, cada envío usa **key = `null`**: se deja que el particionador
por defecto de Kafka (sticky partitioning) reparta la carga entre las
particiones del tópico, que es lo que interesa para estresar el tópico de
forma representativa (evita concentrar todo en una sola partición). Si un
grupo necesita una key fija (p. ej. para probar ordenamiento dentro de una
partición), `event.key` es opcional en el `TestPlan`: si se define, se usa
tal cual (literal, sin templating, igual que el `payload`) para todos los
envíos de ese grupo.

## Estado de la prueba — máquina de estados

Dos enums separados, nunca se mezclan:

- **Estado de la prueba** (`meta.status`): `PENDING → RUNNING →`
  uno de `{CANCELLING → STOPPED, FORCE_STOPPED, COMPLETED, FAILED}`.
  Todos los de la derecha son terminales. `CANCELLING` siempre resuelve a
  `STOPPED` una vez que todos los pods confirman que terminaron su envío en
  curso (o al vencer un timeout de gracia, tras el cual se fuerza igual).
- **Estado de un pod** (`pods[].status`): `RUNNING | COMPLETED |
  DISCONNECTED`. Es informativo para el reporte (`reportComplete`), nunca
  decide el estado de la prueba salvo por el watchdog (decisión 2 del
  diseño), que solo actúa si **todos** los pods están `DISCONNECTED` a la
  vez.
- **Prioridad al escribir `meta.status`:** la escritura es un script Lua
  que solo aplica si el estado actual es `PENDING` o `RUNNING` (nunca
  sobrescribe un estado ya terminal) con esta prioridad si dos eventos
  compiten: `FORCE_STOPPED > FAILED (watchdog) > STOPPED (cancel
  resuelto) > COMPLETED`. En la práctica casi nunca compiten porque
  `FORCE_STOPPED`/`cancel` los dispara un usuario y el watchdog solo actúa
  cuando no hay ningún pod vivo para haber podido recibir esa orden.

## Autenticación del API de control

Decisión explícita para esta versión: el API de control (`/api/tests/*`)
es **de uso interno del clúster, sin autenticación propia** — se asume
protegido por la red (sin exposición pública, p. ej. sin Ingress hacia
afuera o detrás de una malla interna). No se integra Spring Security en
esta versión porque puede iniciar/detener carga pero no toca datos de
negocio reales; si en el futuro se expone fuera del clúster, agregar auth
es un cambio localizado en la capa de controladores, no en la lógica de
coordinación.

## Contrato de API — OpenAPI

```yaml
openapi: 3.0.3
info:
  title: Spring Stress Events Kafka
  version: 1.0.0
paths:
  /api/tests:
    post:
      summary: Inicia un plan de prueba de carga
      requestBody:
        required: true
        content:
          application/json:
            schema: { $ref: '#/components/schemas/TestPlan' }
      responses:
        '202':
          description: Plan aceptado y en ejecución
          content:
            application/json:
              schema: { $ref: '#/components/schemas/TestPlanStarted' }
        '409':
          description: Ya hay una prueba activa
          content:
            application/json:
              schema: { $ref: '#/components/schemas/ConflictError' }
        '400':
          description: TestPlan inválido
          content:
            application/json:
              schema: { $ref: '#/components/schemas/ValidationError' }
  /api/tests/{testId}:
    get:
      summary: Estado + reporte agregado (en vivo o finalizado)
      parameters:
        - { name: testId, in: path, required: true, schema: { type: string, format: uuid } }
      responses:
        '200':
          description: Estado y reporte agregado
          content:
            application/json:
              schema: { $ref: '#/components/schemas/TestReport' }
        '404': { description: No existe ese testId }
  /api/tests/{testId}/cancel:
    post:
      summary: Detención ordenada (termina el envío en curso y para)
      parameters:
        - { name: testId, in: path, required: true, schema: { type: string, format: uuid } }
      responses:
        '200':
          content:
            application/json:
              schema: { $ref: '#/components/schemas/ControlAck' }
  /api/tests/{testId}/stop:
    post:
      summary: Detención forzada (corte inmediato)
      parameters:
        - { name: testId, in: path, required: true, schema: { type: string, format: uuid } }
        - { name: force, in: query, required: true, schema: { type: boolean, enum: [true] } }
      responses:
        '200':
          content:
            application/json:
              schema: { $ref: '#/components/schemas/ControlAck' }
  /api/tests/{testId}/storage:
    get:
      summary: Volcado crudo de las keys de Redis de esta prueba (debug)
      parameters:
        - { name: testId, in: path, required: true, schema: { type: string, format: uuid } }
      responses:
        '200': { description: Mapa key -> valor tal cual está en Redis }

components:
  schemas:
    TestPlan:
      type: object
      required: [testName, topic, groups]
      properties:
        testName: { type: string }
        topic: { type: string }
        maxPods: { type: integer, default: 1, minimum: 1 }
        maxThreadsPerPod: { type: integer, default: 200, minimum: 1 }
        kafkaProducer:
          type: object
          description: Opcional; si se omite, defaults de Spring Kafka
          properties:
            acks: { type: string, enum: ["0", "1", "all"], default: "1" }
            lingerMs: { type: integer, default: 0 }
            batchSize: { type: integer, default: 16384 }
            compressionType: { type: string, enum: [none, gzip, snappy, lz4, zstd], default: none }
            requestTimeoutMs: { type: integer, default: 30000 }
            retries: { type: integer, default: 0 }
        groups:
          type: array
          maxItems: 50
          items: { $ref: '#/components/schemas/ThreadGroup' }
    ThreadGroup:
      type: object
      required: [name, event, schedule]
      properties:
        name: { type: string }
        comments: { type: string, nullable: true }
        event:
          type: object
          required: [name, payload]
          properties:
            name: { type: string, pattern: "^[a-zA-Z0-9_-]+$" }
            key: { type: string, nullable: true, description: "Si se omite, key=null (sticky partitioning)" }
            payload: { type: object, description: "JSON tal cual, máx. 1 MiB por defecto" }
        schedule:
          type: array
          maxItems: 20
          items:
            type: object
            required: [startThreadsCount, initialDelay, holdLoadFor]
            properties:
              startThreadsCount: { type: integer }
              initialDelay: { type: integer, description: segundos }
              startupTime: { type: integer, default: 0, description: segundos }
              holdLoadFor: { type: integer, description: segundos }
              shutdownTime: { type: integer, default: 0, description: segundos }
    TestPlanStarted:
      type: object
      properties:
        testId: { type: string, format: uuid }
        testName: { type: string }
        status: { type: string, enum: [RUNNING] }
        startedAt: { type: string, format: date-time }
        maxPods: { type: integer }
        claimedBy: { type: string }
    ConflictError:
      type: object
      properties:
        error: { type: string, enum: [TEST_ALREADY_RUNNING] }
        message: { type: string }
        currentTest:
          type: object
          properties:
            testId: { type: string, format: uuid }
            testName: { type: string }
            status: { type: string }
            startedAt: { type: string, format: date-time }
    ValidationError:
      type: object
      properties:
        error: { type: string, enum: [INVALID_TEST_PLAN] }
        violations:
          type: array
          items:
            type: object
            properties: { field: { type: string }, message: { type: string } }
    ControlAck:
      type: object
      properties:
        testId: { type: string, format: uuid }
        status: { type: string, enum: [CANCELLING, FORCE_STOPPED] }
    TestReport:
      type: object
      properties:
        testId: { type: string, format: uuid }
        testName: { type: string }
        status: { type: string, enum: [PENDING, RUNNING, CANCELLING, STOPPED, FORCE_STOPPED, COMPLETED, FAILED] }
        startedAt: { type: string, format: date-time }
        finishedAt: { type: string, format: date-time, nullable: true }
        maxPods: { type: integer }
        reportComplete: { type: boolean }
        warnings: { type: array, items: { type: string } }
        pods:
          type: array
          items:
            type: object
            properties:
              hostname: { type: string }
              joinedAt: { type: string, format: date-time }
              lastHeartbeatAt: { type: string, format: date-time }
              status: { type: string, enum: [RUNNING, COMPLETED, DISCONNECTED] }
        activeThreads: { type: integer }
        labels: { type: array, items: { $ref: '#/components/schemas/LabelStats' } }
        total: { $ref: '#/components/schemas/LabelStats' }
    LabelStats:
      type: object
      properties:
        label: { type: string }
        samples: { type: integer }
        averageMs: { type: number }
        medianMs: { type: number }
        pct90Ms: { type: number }
        pct95Ms: { type: number }
        pct99Ms: { type: number }
        minMs: { type: number }
        maxMs: { type: number }
        errorPct: { type: number }
        throughputPerSec: { type: number }
        sentKBPerSec: { type: number }
```

Campos nuevos en el `TestPlan` respecto a la primera versión: `maxPods`,
`maxThreadsPerPod`, `kafkaProducer` (opcional), `event.key` (opcional), y
las reglas de validación de la decisión 8. Se eliminó `onSamplerError`
(decisión del usuario: los errores nunca detienen nada). No hay ningún
campo de pacing/tasa objetivo (ver "Patrón de envío por hilo").

## Observabilidad local (docker-compose)

El `docker-compose` de desarrollo no es solo Kafka + Redis + la app: incluye
un stack de métricas para **ver** la carga en vivo, no solo leerla del JSON
del reporte. Servicios adicionales:

- **`kafka-exporter`** (`danielqsj/kafka-exporter`): expone a Prometheus
  métricas del propio broker/topic — mensajes por partición (de ahí se
  deriva `rate()` = mensajes/seg reales que llegaron a Kafka), lag de
  consumer groups si los hay, particiones bajo-replicadas, estado del
  broker. Esta es la fuente de verdad de "cómo está el Kafka" y de "cómo se
  cargó el topic", independiente de lo que la app cree haber mandado.
- **La app expone `/actuator/prometheus`** (Micrometer +
  `micrometer-registry-prometheus`), con contadores/timers etiquetados por
  `label` (nombre de evento) y por pod: eventos enviados, errores, latencia
  (los mismos datos que ya se acumulan para el reporte, solo que también
  salen por este endpoint para que Prometheus los scrape con granularidad
  fina en el tiempo).
- **`prometheus`**: scrapea `kafka-exporter` y las 3 réplicas de la app
  (`docker-compose` levanta 3 instancias del servicio, acorde a los
  criterios de validación).
- **`grafana`**: con un dashboard provisto (JSON versionado en
  `docker/grafana/dashboards/`) con al menos estos paneles:
  - Mensajes/seg al topic (Kafka, desde `kafka-exporter`) — la serie de
    tiempo real que confirma si el patrón fue constante, rampa o pico.
  - Eventos enviados/seg por `label` (desde la app) — para comparar lo que
    cada grupo generó contra lo que efectivamente llegó al topic.
  - % error por label (detecta fallos de envío sin que detengan la prueba).
  - Hilos activos y pods unidos en el tiempo (para confirmar que los 3 pods
    arrancaron sus rampas alineadas, no desfasadas).
  - Estado del broker (particiones bajo-replicadas, brokers activos).

Con esto, el paso de validación de la sección siguiente se hace mirando el
dashboard de Grafana durante cada corrida, no solo comparando números
finales.

## Criterios de validación / aceptación (obligatorios antes de cerrar)

No basta con que la app compile y responda — hay que demostrar con
evidencia medida que el patrón de carga en el tiempo coincide con lo
configurado, no que todo se disparó de golpe al arrancar. Validación
mínima con `docker-compose` (Kafka + Redis + 3 réplicas de la app):

1. **Escenario constante:** un `schedule` de una sola fila
   (`startThreadsCount` fijo, `holdLoadFor` ≥ 5 min, sin más filas).
   Medir el throughput del topic en ventanas de 10s (vía el reporte
   `GET /api/tests/{id}` en el tiempo, o un consumer de verificación
   aparte) y confirmar que se mantiene aproximadamente estable durante
   toda la ventana, no un pico inicial seguido de silencio.

2. **Escenario de rampa gradual:** varias filas de `schedule` como el
   ejemplo del `TestPlan` del diseño (etapas con `initialDelay`
   creciente y `startThreadsCount` que sube), igual al gráfico
   "staircase" de Ultimate Thread Group. Confirmar que el throughput
   medido sube en escalones en los tiempos esperados (`t=initialDelay`
   de cada fila ± margen), **no** todos los hilos arrancando en `t=0`.

3. **Escenario de picos:** una fila con `startupTime=0` y
   `startThreadsCount` alto por un `holdLoadFor` corto, intercalada con
   filas de carga baja antes y después, para confirmar que el pico se ve
   acotado en el tiempo (sube y baja donde corresponde) y no se arrastra
   ni se adelanta.

4. **Repetir los 3 escenarios con 2 pods y con 3 pods** uniéndose a la
   misma prueba (`maxPods=3`), confirmando: (a) los tres aparecen en
   `pods[]` con estado `RUNNING`, (b) el throughput total es
   aproximadamente la suma de lo que cada pod generaría solo (dado que
   cada pod corre el plan completo — ver Non-goals), y (c) las rampas de
   los tres pods están alineadas en el tiempo (comparten el mismo
   `startedAt`), no desfasadas por cuándo cada pod se unió.

5. Cada corrida debe durar al menos 5 minutos reales y quedar con
   evidencia reproducible: captura del dashboard de Grafana (panel de
   mensajes/seg al topic) mostrando la forma esperada de la curva — no
   basta con revisar los totales finales del reporte, hay que ver la
   serie de tiempo real.

Esto se ejecuta como parte de la verificación final del plan de
implementación (antes de marcar el trabajo como terminado), no como un
test unitario aislado.

## Lo que queda a criterio del implementador

- Librería/forma exacta de serializar el `HDRHistogram` (el formato nativo
  de compresión de la librería es la opción por defecto razonable).
- Nombre exacto de las propiedades Spring para las credenciales de
  Event Hub (seguir la convención estándar de `spring-kafka` /
  documentación de Event Hub, mientras no aparezcan en el `TestPlan`).
- Estructura interna de paquetes/clases Java.
- Mecanismo exacto del polling de pods no-iniciadores (intervalo por
  defecto propuesto: 5s: puede ajustarse).
