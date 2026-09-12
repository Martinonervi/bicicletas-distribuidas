# Sistema de alquiler de bicicletas distribuido

> Trabajo práctico de la materia **Programación Concurrente** (FIUBA - UBA), 1C2026.
> Implementado con el modelo de actores en Rust, con elección de líder (Bully) y commit de dos fases.

### Integrantes

- Martino Nervi - 111829
- Francisco Serrano - 111813
- Ignacio Zanoni Mutti - 110884

## Índice

- [Arquitectura](#arquitectura)
- [Procesos del sistema](#procesos-del-sistema)
  - [Proceso `app`](#proceso-app)
  - [Proceso `pagos`](#proceso-pagos)
  - [Proceso `estacion`](#proceso-estacion)
  - [Estación líder](#estación-líder)
- [Entidades internas de la estación](#entidades-internas-de-la-estación)
  - [ActorRed](#actorred)
  - [EstadoLocal](#estadolocal)
  - [ConexionActor](#conexionactor)
  - [StdinActor](#stdinactor)
  - [Slot](#slot)
  - [CoordinadorActor](#coordinadoractor)
- [Herramientas de concurrencia distribuida](#herramientas-de-concurrencia-distribuida)
  - [Elección de líder (Bully)](#1-elección-de-líder-bully)
  - [Commit de dos fases](#2-commit-de-dos-fases)
- [Casos de interés](#casos-de-interés)
- [Decisiones de diseño y alternativas consideradas](#decisiones-de-diseño-y-alternativas-consideradas)
- [Cambios desde la primera entrega](#cambios-desde-la-primera-entrega)
- [Ejecución](#ejecución)


---

## Arquitectura

El sistema se compone de tres tipos de procesos independientes:

![Arquitectura general](docs/architecture.svg)

> El diagrama muestra los 3 procesos y sus conexiones. La app solo habla con la estación más cercana. Las estaciones hablan entre sí para sincronizar estado global, con una de ellas cumpliendo el rol de líder. Todas las estaciones hablan con pagos para el commit de dos fases. Los actores internos de la estación se comunican por canales internos.



---

## Procesos del sistema

### Proceso `app`

**Finalidad:** representa la aplicación del usuario. Permite consultar disponibilidad, alquilar y devolver bicicletas. Siempre habla con la estación más cercana.

**Estado interno:**

```rust
struct App {
    user_id: UserId,
    ubicacion: (f64, f64),
    estaciones: Vec<InfoEstacion>,       // leído de estaciones.json al arrancar
    alquiler_activo: Option<AlquilerActivo>,
}

struct AlquilerActivo {
    bici_id: BiciId,
    estacion_id: EstacionId,
    inicio: DateTime,
    token_preauth: Option<String>,       // None si se alquiló offline
}

struct InfoEstacion {
    estacion_id: EstacionId,
    addr: SocketAddr,
    ubicacion: (f64, f64),
}
```

**Mensajes que envía:**

| Destino | Mensaje | Descripción                                                                                                |
|---|---|------------------------------------------------------------------------------------------------------------|
| Estación | `ConsultarDisponibilidad { ubicacion }` | Pide estaciones cercanas ordenadas por proximidad al usuario |
| Estación | `SolicitarAlquiler { user_id, bici_id }` | Inicia alquiler de la bici elegida por el usuario                                                        |
| Estación | `DevolverBici { user_id, bici_id, inicio, token_preauth }` | Devuelve bici                                                                                              |

**Mensajes que recibe:**

| Origen | Mensaje | Reacción |
|---|---|---|
| Estación | `DisponibilidadRes { estaciones }` | Muestra lista al usuario |
| Estación | `AlquilerOk { bici_id, token_preauth, inicio }` | Guarda alquiler activo localmente |
| Estación | `AlquilerError { motivo }` | Muestra error al usuario |
| Estación | `DevolucionOk { monto }` | Limpia alquiler activo, muestra monto |

**Protocolo:** TCP. La app abre una conexión a la estación más cercana y la mantiene durante la sesión. Serialización JSON sobre el stream.

---

### Proceso `pagos`

**Finalidad:** simula el servicio bancario. Recibe pre-autorizaciones al alquilar y cobros al devolver.

**Estado interno:**

```rust
struct Pagos {
    autorizaciones: HashMap<String, Autorizacion>,
}

struct Autorizacion {
    user_id: UserId,
    monto_preauth: f64,
}
```

**Mensajes que envía:**

| Destino | Mensaje | Descripción |
|---|---|---|
| Estación | `PagosResp::Ok { alquiler_id, token }` | Pre-autorización o cobro aceptado |
| Estación | `PagosResp::Rechazado { alquiler_id, motivo }` | Pre-autorización o cobro rechazado |

**Mensajes que recibe:**

| Origen | Mensaje | Descripción |
|---|---|---|
| Estación | `PreAutorizar { alquiler_id, user_id, monto }` | Pre-autoriza la tarjeta al iniciar un alquiler (fase 1 del 2PC) |
| Estación | `Commit { alquiler_id }` | Confirma que la pre-autorización queda activa (fase 2 del 2PC) |
| Estación | `Cobrar { token, monto_real }` | Cobra el monto final al devolver la bici |
| Estación | `Revertir { token }` | Revierte una pre-autorización (abort del 2PC o rollback) |

**Protocolo:** TCP. Escucha en un puerto fijo. Las estaciones inician la conexión. Serialización JSON sobre el stream.

---

### Proceso `estacion`

**Finalidad:** representa una estación física. Es el proceso más complejo del sistema. Actúa de intermediario entre la app, el líder y pagos. Contiene varios actores internos.

**Actores async (tokio tasks):**

```
Proceso estación
├── Task listener TCP        (acepta conexiones, spawnea ConexionActors)
├── ConexionActor 1..N       (una task por app conectada)
├── CoordinadorActor         (serializa pedidos, orquesta 2PC)
├── SlotActor 1..N           (una task por slot físico)
├── ActorRed                 (maneja la salida a la red)
└── StdinActor               (lee stdin async, manda a CoordinadorActor)
```

**Mensajes que envía**:

| Destino                         | Mensaje | Descripción                                         |
|---------------------------------|---|-----------------------------------------------------|
| App                             | `DisponibilidadRes { estaciones }` | Lista de estaciones con disponibilidad              |
| App                             | `AlquilerOk { bici_id, token_preauth, inicio }` | Alquiler confirmado                                 |
| App                             | `AlquilerError { motivo }` | Alquiler rechazado                                  |
| App                             | `DevolucionOk { monto }` | Devolución completada                               |
| Pagos                           | `PreAutorizar { alquiler_id, user_id, monto }` | Pre-autoriza la tarjeta al iniciar un alquiler      |
| Pagos                           | `Commit { alquiler_id }` | Confirma la pre-autorización (fase 2 del 2PC)       |
| Pagos                           | `Cobrar { token, monto_real }` | Cobra el monto final al devolver la bici            |
| Pagos                           | `Revertir { token }` | Revierte una pre-autorización (rollback)            |
| Líder                           | `ConsultarAlquiler { bici_id }` | Pide info del alquiler activo de una bici (necesario en devoluciones cross-station) |
| Estaciones con ID mayor         | `Election { station_id }` | Inicia elección Bully al detectar caída del líder   |
| Estación que inició la elección | `Ok` | Indica que una estación de mayor ID toma el proceso |
| Todas las estaciones            | `Coordinator { lider_id, lider_addr }` | Anuncia que ganó la elección y asume como líder     |
| Cualquier estación              | `Heartbeat` | Verifica si la estación sigue activa                |
| Estación que mandó Heartbeat    | `HeartbeatAck` | Confirma que sigue activo                           |

**Mensajes que recibe**:

| Origen | Mensaje | Descripción                                                         |
|---|---|---------------------------------------------------------------------|
| App | `ConsultarDisponibilidad { ubicacion }` | Pide estaciones cercanas ordenadas por proximidad al usuario |
| App | `SolicitarAlquiler { user_id, bici_id }` | Inicia alquiler de la bici elegida por el usuario                   |
| App | `DevolverBici { user_id, bici_id, inicio, token_preauth }` | Devuelve bici                                                       |
| Pagos | `PagosResp::Ok { alquiler_id, token }` | Pre-autorización o cobro aceptado                                   |
| Pagos | `PagosResp::Rechazado { alquiler_id, motivo }` | Pre-autorización o cobro rechazado                                  |
| Líder | `AlquilerInfoRes { user_id, station_origen, inicio, token_preauth }` | Respuesta a `ConsultarAlquiler`; usada en devoluciones cross-station |
| Estación con ID menor  | `Election { station_id }` | Responde `Ok` y continúa el proceso Bully si corresponde            |
| Estación con ID mayor  | `Ok` | Otra estación tomó el proceso de elección                           |
| Nueva estación líder  | `Coordinator { lider_id, lider_addr }` | Actualiza el líder conocido                                         |
| Cualquier estación  | `Heartbeat` | Responde `HeartbeatAck`                                   |
| Cualquier estación  | `HeartbeatAck` | Confirma que sigue vivo                                             |
| Líder | `AlquilerForzadoCerrado { bici_id, user_id, monto }` | Cierra el alquiler en `EstadoLocal` marcándolo como cerrado por penalidad |
| Líder | `DevolucionCrossStation { bici_id, user_id, monto }` | Cierra el alquiler en `EstadoLocal` cuando la bici fue devuelta en otra estación |

**Protocolo:** TCP. Acepta conexiones de apps (puerto de apps) y mantiene conexiones salientes hacia el líder y pagos (gestionadas por `ActorRed`). Serialización JSON sobre el stream.

---

### Estación líder

**Finalidad:** una de las estaciones asume el rol de líder y mantiene el estado global del sistema — disponibilidad de bicis y slots en cada estación. Es una estación normal con responsabilidades adicionales: responde consultas de disponibilidad global y recibe actualizaciones de las demás. Si el líder cae, las estaciones corren Bully para elegir uno nuevo.

![Topología con elección de líder](docs/architecture-leader.svg)



```rust
rol: RolEstacion,  // Lider | Normal

enum RolEstacion {
    Lider {
        estado_global: HashMap<StationId, EstadoEstacion>,
        alquileres_activos: HashMap<BiciId, AlquilerInfo>, //todos los alquileres activos
        eventos_pendientes: VecDeque<Evento>,
        monitor_handle: JoinHandle<()>, //tarea periódica que detecta alquileres vencidos
    },
    Normal { lider_addr: SocketAddr },
}

struct EstadoEstacion {
    addr: SocketAddr,
    location: (f64, f64),
    bicis_disponibles: Vec<BiciId>,
    slots_libres: usize,
    ultima_actualizacion: DateTime,
}

struct Evento {
    station_id: StationId,
    lamport: u64,
    tipo: TipoEvento,
}

enum TipoEvento {
    Alquiler { bici_id: BiciId, user_id: UserId, slot_id: SlotId, inicio: DateTime },
    Devolucion { bici_id: BiciId, user_id: UserId, monto: f64, fin: DateTime },
}

struct AlquilerInfo {
    user_id: UserId,
    station_origen: StationId,
    inicio: DateTime,
    token_preauth: Option<String>,
}
```

Cada acción relevante del sistema (alquiler, devolución) se registra como un `Evento` con su timestamp de Lamport. Cuando una estación se reconecta tras un período offline, manda todos sus eventos acumulados al líder. El líder los ordena por timestamp y reconstruye el estado correcto.
Si llega un evento incoherente — por ejemplo una devolución cuyo alquiler todavía no llegó porque la estación de origen sigue offline — el líder lo guarda en `eventos_pendientes` y espera el evento complementario. Cuando llega, los reconcilia en orden.

Nota: los relojes de Lamport son un tema que aún no fue dictado en la cursada al momento de esta entrega. Sin embargo, investigando sobre el problema de sincronización de eventos distribuidos offline, consideramos que es la herramienta más adecuada para este caso de uso y la incluimos como parte del diseño a modo de propuesta.

**Mensajes que envía** (en su rol de líder):

| Destino | Mensaje | Descripción |
|---|---|---|
| Estación | `DisponibilidadRes { estaciones }` | Todas las estaciones del sistema ordenadas por distancia a la ubicación consultada, cada una con su disponibilidad actual |
| Estación | `AlquilerInfoRes { user_id, station_origen, inicio, token_preauth }` | Responde a `ConsultarAlquiler`; permite devoluciones cross-station |
| Estación | `SyncOk { ids_confirmados }` | Confirma eventos recibidos |
| Estación origen | `DevolucionCrossStation { bici_id, user_id, monto }` | Notifica a la estación donde se originó el alquiler que la bici fue devuelta en otra estación, para que cierre el alquiler en su `EstadoLocal` |
| Estación origen | `AlquilerForzadoCerrado { bici_id, user_id, monto }` | El líder detectó un alquiler vencido, cobró la penalidad a pagos y notifica a la estación para que cierre el alquiler en su estado local |

**Mensajes que recibe** (en su rol de líder, desde otras estaciones):

| Origen | Mensaje | Reacción |
|---|---|---|
| Estación | `ConsultarDisponibilidad { location }` | Devuelve estaciones ordenadas por cercanía |
| Estación | `ConsultarAlquiler { bici_id }` | Busca info del alquiler activo de esa bici; usado en devoluciones cross-station |
| Estación | `ActualizarEstado { station_id, bicis, slots }` | Actualiza estado global |
| Estación | `SyncEventos { eventos }` | Ordena los eventos por reloj de Lamport y reconstruye el estado global |

**Protocolo:** TCP. El líder es también una estación; las demás estaciones se conectan a él por TCP para sincronizar estado y correr el Bully. Serialización JSON sobre el stream.

---

## Entidades internas de la estación

![Comunicación interna del Coordinador](docs/architecture-coordinator.svg)

### ActorRed

**Finalidad:** abstrae la conectividad hacia el líder y pagos. El coordinador nunca sabe si hay red — simplemente manda mensajes y el `ActorRed` decide si mandarlos ahora o encolarlos.

**Estado interno:**

```rust
struct ActorRed {
    lider_addr: SocketAddr,
    pagos_addr: SocketAddr,
    conexion_lider: Option<TcpStream>,
    conexion_pagos: Option<TcpStream>,
    cola_pendiente: VecDeque<MsgPendiente>,
    coord_tx: Sender<CoordMsg>,
}
```

**Rol de mensajero:** el ActorRed no genera lógica propia — actúa como proxy bidireccional. Todo lo que le llega del Coordinador lo reenvía al líder o a pagos (encolándolo si no hay red, sin notificar al Coordinador). Todo lo que responden el líder o pagos lo reenvía al Coordinador. Cuando la conexión se restablece, vacía la cola y notifica al Coordinador con `Reconectado`.

**Mensajes que recibe:**

Del Coordinador (mpsc) — los encola si no hay red:

| Origen | Mensaje | Acción |
|---|---|---|
| Coordinador (mpsc) | `PreAutorizar { alquiler_id, user_id, monto }` | Reenvía a pagos por TCP |
| Coordinador (mpsc) | `Commit { alquiler_id }` | Reenvía a pagos por TCP |
| Coordinador (mpsc) | `Cobrar { token, monto_real }` | Reenvía a pagos por TCP |
| Coordinador (mpsc) | `Revertir { token }` | Reenvía a pagos por TCP |
| Coordinador (mpsc) | `ActualizarEstado { station_id, bicis, slots }` | Reenvía al líder por TCP |
| Coordinador (mpsc) | `ConsultarDisponibilidad { location }` | Reenvía al líder por TCP |
| Coordinador (mpsc) | `ConsultarAlquiler { bici_id }` | Reenvía al líder por TCP |

De la red (TCP):

| Origen | Mensaje | Acción |
|---|---|---|
| Líder (TCP) | `DisponibilidadRes { estaciones }` | Reenvía al Coordinador vía mpsc |
| Líder (TCP) | `AlquilerInfoRes { user_id, station_origen, inicio, token_preauth }` | Reenvía al Coordinador vía mpsc |
| Líder (TCP) | `SyncOk { ids_confirmados }` | Reenvía al Coordinador vía mpsc |
| Líder (TCP) | `DevolucionCrossStation { bici_id, user_id, monto }` | Reenvía al Coordinador vía mpsc |
| Líder (TCP) | `AlquilerForzadoCerrado { bici_id, user_id, monto }` | Reenvía al Coordinador vía mpsc |
| Pagos (TCP) | `PagosResp::Ok { alquiler_id, token }` | Reenvía al Coordinador como `PagosReady` |
| Pagos (TCP) | `PagosResp::Rechazado { alquiler_id, motivo }` | Reenvía al Coordinador como `PagosAbort` |

**Mensajes que envía:**

Al Coordinador (mpsc) — traducciones de respuestas externas:

| Destino | Mensaje | Descripción |
|---|---|---|
| Coordinador (mpsc) | `PagosReady { alquiler_id, token }` | Pagos aceptó la pre-autorización |
| Coordinador (mpsc) | `PagosAbort { alquiler_id, motivo }` | Pagos rechazó la pre-autorización |
| Coordinador (mpsc) | `DisponibilidadRes { estaciones }` | Respuesta del líder a consulta de disponibilidad |
| Coordinador (mpsc) | `AlquilerInfoRes { user_id, station_origen, inicio, token_preauth }` | Respuesta del líder a `ConsultarAlquiler` |
| Coordinador (mpsc) | `DevolucionCrossStation { bici_id, user_id, monto }` | Notifica al coordinador que la bici fue devuelta en otra estación |
| Coordinador (mpsc) | `AlquilerForzadoCerrado { bici_id, user_id, monto }` | Notifica al coordinador que el líder cerró el alquiler por penalidad |
| Coordinador (mpsc) | `Reconectado` | Conexión con líder/pagos restablecida |

A la red (TCP):

| Destino | Mensaje | Descripción |
|---|---|---|
| Líder (TCP) | `ConsultarDisponibilidad { location }` | Pide estado global de estaciones |
| Líder (TCP) | `ConsultarAlquiler { bici_id }` | Pide info del alquiler activo de una bici |
| Líder (TCP) | `ActualizarEstado { station_id, bicis, slots }` | Notifica cambio de estado local |
| Líder (TCP) | `SyncEventos { eventos }` | Envía eventos pendientes al reconectarse |
| Pagos (TCP) | `PreAutorizar { alquiler_id, user_id, monto }` | Pre-autoriza tarjeta al iniciar alquiler |
| Pagos (TCP) | `Commit { alquiler_id }` | Confirma la pre-autorización (fase 2 del 2PC) |
| Pagos (TCP) | `Cobrar { token, monto_real }` | Cobra monto final al devolver |
| Pagos (TCP) | `Revertir { token }` | Revierte pre-autorización en rollback |

---

### EstadoLocal

**Finalidad:** persistencia en disco. No es un actor sino un struct que el coordinador llama directamente. Garantiza que ante una caída del proceso, los alquileres en curso no se pierden.

**Estado interno:**

```rust
struct EstadoLocal {
    path: PathBuf,
}

struct Alquiler {
    id: AlquilerId,
    user_id: UserId,
    bici_id: BiciId,
    slot_id: SlotId,
    inicio: DateTime,
    fin: Option<DateTime>,
    monto: Option<f64>,
    token_preauth: Option<String>,
    lamport: u64,
    sincronizado: bool,
}
```

El archivo se escribe en cada operación para minimizar pérdida de datos. Formato JSON.

---

### ConexionActor

**Finalidad:** maneja una conexión TCP individual con una app. Se spawnea una task por cada app que se conecta a la estación. Lee mensajes de la app, los reenvía al `CoordinadorActor`, y escribe las respuestas del coordinador de vuelta al socket.

**Estado interno:**

```rust
struct ConexionActor {
    stream: TcpStream,
    coord_tx: Sender<CoordMsg>,
}
```

**Mensajes que envía:**

| Destino | Mensaje | Descripción |
|---|---|---|
| CoordinadorActor (mpsc) | `SolicitarAlquiler { user_id, bici_id }` | Reenvía pedido de alquiler de la app |
| CoordinadorActor (mpsc) | `DevolverBici { user_id, bici_id, inicio, token_preauth }` | Reenvía devolución de la app |
| CoordinadorActor (mpsc) | `ConsultarDisponibilidad { location }` | Reenvía consulta de disponibilidad con la ubicación del usuario |

**Mensajes que recibe:**

| Origen | Mensaje | Reacción |
|---|---|---|
| App (TCP) | `SolicitarAlquiler` / `DevolverBici` / `ConsultarDisponibilidad` | Deserializa y reenvía al coordinador vía mpsc |
| CoordinadorActor (mpsc) | `AlquilerOk` / `AlquilerError` / `DevolucionOk` / `DisponibilidadRes` | Serializa y escribe al socket TCP de la app |

**Protocolo:** TCP. El `ConexionActor` mantiene un `TcpStream` con la app durante toda la sesión. Serialización JSON sobre el stream.

---

### StdinActor

**Finalidad:** lee líneas de stdin de forma asíncrona y las reenvía al `CoordinadorActor` como eventos de sensor. Simula la detección física de una bicicleta en un slot. Es la única fuente de entrada manual del proceso estación.

**Estado interno:**

```rust
struct StdinActor {
    coord_tx: Sender<CoordMsg>,
}
```

Input esperado: líneas con formato `<slot_id> <bici_id>`, por ejemplo `3 bici_007`.

**Mensajes que envía:**

| Destino | Mensaje | Descripción |
|---|---|---|
| CoordinadorActor (mpsc) | `BiciDetectada { slot_id: SlotId, bici_id: BiciId }` | Sensor detectó una bicicleta acercándose al slot |

**Protocolo:** stdin. No hay protocolo de red; la comunicación es únicamente local vía mpsc.

---

### Slot

**Finalidad:** representa un slot físico. Gestiona su propio estado mediante una máquina de estados. No conoce otros slots ni al sistema global.

**Estado interno:**

```rust
struct Slot {
    slot_id: SlotId,
    estado: EstadoSlot,
    coord_tx: Sender<CoordMsg>,
}

enum EstadoSlot {
    Disponible { bici_id: BiciId },
    EnTransaccion { bici_id: BiciId },
    Alquilada { bici_id: BiciId, user_id: UserId, desde: DateTime },
}
```

**Transiciones de estado:**

```
Disponible { bici_id } ──── Prepare ────► EnTransaccion { bici_id }
EnTransaccion { bici_id } ──── Commit ────► Alquilada { bici_id, user_id, desde }
EnTransaccion { bici_id } ──── Abort  ────► Disponible { bici_id }
Alquilada { bici_id, .. } ──── Liberar ────► Disponible { bici_id }
```

**Reacción ante `Prepare`:**
- Si `Disponible { bici_id }` → pasa a `EnTransaccion { bici_id }`, responde `SlotReady` al coordinador.
- Si `EnTransaccion` o `Alquilada` → responde `SlotAbort`.

**Mensajes que envía:**

| Destino | Mensaje | Descripción |
|---|---|---|
| Coordinador (mpsc) | `SlotReady { alquiler_id }` | Slot disponible, listo para commit |
| Coordinador (mpsc) | `SlotAbort { alquiler_id }` | Slot ocupado, abortar transacción |

**Mensajes que recibe:**

| Origen | Mensaje | Descripción |
|---|---|---|
| Coordinador (mpsc) | `Prepare { alquiler_id, user_id, bici_id }` | Fase 1 del 2PC — reserva el slot |
| Coordinador (mpsc) | `Commit { bici_id, user_id, desde }` | Confirma el alquiler, slot pasa a `Alquilada` |
| Coordinador (mpsc) | `Abort` | Cancela la reserva, slot vuelve a `Disponible` |
| Coordinador (mpsc) | `Liberar { bici_id }` | Marca el slot como libre tras devolución |

---

### CoordinadorActor

**Finalidad:** núcleo de la estación. Procesa pedidos de alquiler y devolución de a uno, orquesta el commit de dos fases y mantiene el estado de las transacciones en curso.

**Estado interno:**

```rust
struct Coordinador {
    station_id: StationId,
    location: (f64, f64),
    slots: HashMap<SlotId, Sender<SlotMsg>>,
    disponibles: HashMap<SlotId, BiciId>,  // slots con bici disponible para alquilar
    alquileres_activos: HashMap<BiciId, AlquilerInfo>,
    alquileres_pendientes: HashMap<AlquilerId, EstadoCommit>,
    actor_red_tx: Sender<RedMsg>,
    estado_local: EstadoLocal, //info local de la estacion
    cache_disponibilidad: Option<Vec<EstadoEstacion>>, //info global que mando el lider
    rol: RolEstacion,
}

struct EstadoCommit {
    slot_id: SlotId,
    bici_id: BiciId,
    user_id: UserId,
    slot_ready: bool,
    pagos_ready: bool,
    resp_tx: oneshot::Sender<CoordResp>, //para responderle al thread de conexión que tiene el socket con la app 
}
```

**Reacción ante `SolicitarAlquiler`:**
1. Busca en `disponibles` el slot que tiene esa `bici_id`; si no existe o ya no está libre, responde `AlquilerError`.
2. Arranca commit de dos fases: manda `Prepare { alquiler_id, user_id, bici_id }` al slot y `PreAutorizar` a pagos simultáneamente sin bloquear.
3. Guarda estado pendiente `{ slot_ready: false, pagos_ready: false }`.
4. Cuando llegan `SlotReady` y `PagosReady`: manda `Commit { bici_id, user_id, desde }` al slot y `Commit { alquiler_id }` a pagos, persiste el alquiler, actualiza el líder. Responde `AlquilerOk { bici_id, token_preauth, inicio }` a la app.
5. Si llega algún `Abort`: manda `Abort` al slot y, si Pagos había respondido `PagosReady`, `Revertir { token }` a pagos. Responde `AlquilerError` a la app.

**Reacción ante `BiciDetectada`**:
1. Verifica que el slot esté `Alquilada`. Si está `Disponible`, ignora el evento.
2. Busca alquiler activo de esa bici.
3. Calcula monto según tiempo transcurrido.
4. Cobra a pagos si hay token, o cobra directo si no hay.
5. Manda `Liberar` al slot.
6. Cierra alquiler en `EstadoLocal`.
7. Sincroniza con el líder via `ActorRed`.

**Mensajes que envía:**

| Destino          | Mensaje | Descripción |
|------------------|---|---|
| Slot (mpsc)      | `Prepare { alquiler_id, user_id, bici_id }` | Fase 1 del 2PC |
| Slot (mpsc)      | `Commit { bici_id, user_id, desde }` | Confirma alquiler en el slot; slot pasa a `Alquilada` |
| Slot (mpsc)      | `Abort` | Revierte reserva del slot |
| Slot (mpsc)      | `Liberar { bici_id }` | Marca el slot como libre tras devolución física |
| ActorRed (mpsc)  | `PreAutorizar { alquiler_id, user_id, monto }` | Fase 1 del 2PC hacia pagos |
| ActorRed (mpsc)  | `Commit { alquiler_id }` | Fase 2 del 2PC hacia pagos |
| ActorRed (mpsc)  | `Cobrar { token, monto_real }` | Cobro final al devolver |
| ActorRed (mpsc)  | `Revertir { token }` | Rollback de pre-autorización |
| ActorRed (mpsc)  | `ActualizarEstado { station_id, bicis, slots }` | Sync con líder |
| ActorRed (mpsc)  | `ConsultarAlquiler { bici_id }` | Consulta info del alquiler activo al líder (devoluciones cross-station) |
| ConexionActor (mpsc) | `CoordResp` (AlquilerOk / AlquilerError / DevolucionOk / DisponibilidadRes) | Respuesta al pedido original |

**Mensajes que recibe:**

| Origen                 | Mensaje | Descripción |
|------------------------|---|---|
| ConexionActor (mpsc) | `SolicitarAlquiler { user_id, bici_id }` | Inicia alquiler |
| ConexionActor (mpsc) | `DevolverBici { user_id, bici_id, inicio, token_preauth }` | Devuelve bici |
| ConexionActor (mpsc) | `ConsultarDisponibilidad { location }` | Pide disponibilidad de estaciones |
| Slot (mpsc)            | `SlotReady { alquiler_id }` | Slot disponible, listo para commit |
| Slot (mpsc)            | `SlotAbort { alquiler_id }` | Slot ocupado, abortar transacción |
| ActorRed (mpsc)        | `PagosReady { alquiler_id, token }` | Pagos aceptó la pre-autorización |
| ActorRed (mpsc)        | `PagosAbort { alquiler_id, motivo }` | Pagos rechazó la pre-autorización |
| ActorRed (mpsc)        | `AlquilerInfoRes { user_id, station_origen, inicio, token_preauth }` | Respuesta del líder a `ConsultarAlquiler` |
| ActorRed (mpsc)        | `Reconectado` | Conexión con líder/pagos restablecida |
| ActorRed (mpsc)        | `AlquilerForzadoCerrado { bici_id, user_id, monto }` | Cierra el alquiler en `EstadoLocal` marcándolo como cerrado por penalidad |
| ActorRed (mpsc)        | `DevolucionCrossStation { bici_id, user_id, monto }` | Cierra el alquiler en `EstadoLocal` cuando la bici fue devuelta en otra estación |
| StdinActor (mpsc)      | `BiciDetectada { slot_id, bici_id }` | Sensor detectó bici en slot |

---

## Herramientas de concurrencia distribuida

### 1. Elección de líder (Bully)

**Problema que resuelve:** el líder puede caer. El sistema debe continuar funcionando sin intervención manual, eligiendo automáticamente un nuevo líder entre las estaciones activas.

**Algoritmo:** Bully. Cuando una estación detecta que el líder no responde, inicia una elección mandando `Election` a todas las estaciones con ID mayor. Si alguna responde `Ok`, esa estación continúa el proceso. Si nadie responde, la estación que inició se proclama líder y manda `Coordinator` a todas.

```
Est_01 detecta caída del líder (Est_04)
Est_01 → Est_02, Est_03: Election
Est_03 responde Ok → Est_03 continúa
Est_03 → (nadie con ID mayor activo)
Est_03 → todas: Coordinator { lider_id: Est_03, lider_addr }
```

La estación con mayor ID entre las que responden gana. El nuevo líder reconstruye el estado global con los eventos que las estaciones le mandan al reconectarse.

**Mensajes:**

```rust
enum BullyMsg {
    Election { station_id: StationId },
    Ok,
    Coordinator { lider_id: StationId, lider_addr: SocketAddr },
    Heartbeat, 
    HeartbeatAck,
}
```

### 2. Commit de dos fases

**Problema que resuelve:** el alquiler involucra dos operaciones que deben ser atómicas — pre-autorizar la tarjeta y liberar la bici. Si una falla y la otra no, el sistema queda inconsistente.

**Participantes:**
- Coordinador (árbitro de la transacción)
- Slot (participante)
- Pagos (participante)

**Fase 1 — Prepare:**
```
Coordinador → Slot:  Prepare { alquiler_id, user_id, bici_id }
Coordinador → Pagos: PreAutorizar { alquiler_id, user_id, monto_estimado }
(ambos mensajes simultáneos, coordinador no bloquea)

Slot  → Coordinador: SlotReady  | SlotAbort
Pagos → Coordinador: PagosReady | PagosAbort
```

**Fase 2 — Commit o Abort:**
```
Si ambos Ready:
  Coordinador → Slot:  Commit { bici_id, user_id, desde }
  Coordinador → Pagos: Commit { alquiler_id }
  Coordinador → App:   AlquilerOk { bici_id, token_preauth, inicio }

Si alguno Abort:
  Coordinador → Slot:  Abort
  Coordinador → Pagos: Revertir { token }  // solo si Pagos había mandado PagosReady
  Coordinador → App:   AlquilerError { motivo }
```

**Modo offline:** si no hay red, el coordinador no puede contactar a pagos. Ejecuta solo la fase del slot sin pre-autorización. El alquiler se marca como `token_preauth: None`. Al devolver, la estación cobra directamente sin token. Tradeoff consciente: disponibilidad sobre consistencia.

Nota: el commit de dos fases es un mecanismo que aún no fue dictado en la cursada al momento de esta entrega. Se incluye como propuesta de diseño tras investigar las herramientas disponibles para garantizar atomicidad distribuida.

---

## Casos de interés

### Caso feliz: alquiler y devolución completos

```
1. App lee estaciones.json, calcula estación más cercana
2. App → Estación: ConsultarDisponibilidad { location }
3. Estación → Líder: dame estado global
4. Líder → Estación: [lista actualizada]
5. Estación cachea y responde a la app
6. App → Estación: SolicitarAlquiler { user_id, bici_id }  
7. Coordinador arranca 2PC: Prepare a slot y pagos simultáneamente
8. Ambos responden Ready
9. Coordinador hace Commit a ambos
10. App recibe AlquilerOk { bici_id, token_preauth, inicio }
11. [usuario usa la bici]
12. App → Estación_07: DevolverBici { user_id, bici_id, inicio, token_preauth }
13. Coordinador asegura bici en slot
14. Coordinador cobra a pagos con el token
15. App recibe DevolucionOk { monto }
```

### Caso: líder temporalmente no disponible (sin elección)

```
App → Estación: ConsultarDisponibilidad { location }
Estación → Líder: [timeout]
Estación responde con caché local (posiblemente desactualizado)
Alquiler y devolución siguen funcionando normalmente
```

### Caso: caída del líder (elección Bully)

```
Líder (Est_04) no responde al heartbeat
Est_01 detecta la caída, inicia Bully
Est_01 → Est_02, Est_03: Election
Est_03 responde Ok, asume el proceso
Est_03 → (nadie con ID mayor activo)
Est_03 → todas: Coordinator { lider_id: Est_03, lider_addr }
Est_03 asume rol de líder
Est_03 reconstruye estado global
```

### Caso: estación offline al alquilar

```
App → Estación: SolicitarAlquiler { user_id, bici_id }
Coordinador no puede contactar a pagos
Coordinador ejecuta solo la fase del slot
Alquiler registrado sin pre-autorización, token_preauth = None
Alquiler guardado en EstadoLocal con timestamp Lamport
ActorRed encola el sync para cuando vuelva la red
```

### Caso: bicicleta nunca devuelta

```
[tarea MonitorAlquileres corre periódicamente en el líder]

1. Líder itera alquileres_activos
2. Detecta: bici_007 supero el UMBRAL de tiempo 
3. Si token_preauth != None:
   Líder → Pagos: Cobrar { token, MONTO_PENALIDAD }
   Líder → station_origen: AlquilerForzadoCerrado { bici_id, user_id, monto }
   station_origen cierra el alquiler en EstadoLocal marcándolo como cerrado por penalidad
   Líder elimina el alquiler de alquileres_activos
4. Si token_preauth == None (alquiler offline):
   Líder loggea el caso — no hay token para cobrar
```

### Caso: devolución física offline

```
Usuario acerca bici al slot con alquiler activo (estado Alquilada)
Thread stdin lee: "3 bici_007"
Coordinador recibe BiciDetectada { slot_id: 3, bici_id: bici_007 }
Le informa el monto, y lo guarda para poder cobrarle cuando este online
Cierra alquiler en EstadoLocal
```


---

## Decisiones de diseño y alternativas consideradas

### Relojes de Lamport para sincronización offline

Cada evento lleva un contador lógico de Lamport. Cuando el lider recibe eventos de una estación que estuvo desconectada, los ordena por este contador para reconstruir el orden correcto. Si llega un evento incoherente (devolución sin alquiler previo), el lider lo guarda en cola de pendientes y espera el evento complementario con timeout configurable.

### Minimización de mensajes en la red

El sistema minimiza el tráfico de red enviando mensajes sólo a los nodos relevantes. La app siempre se conecta únicamente a la estación más cercana según la ubicación del usuario, sin broadcast. Las estaciones solo contactan al líder cuando necesitan estado global o sincronizar un evento (alquiler/devolución). El líder responde directamente a la estación consultante. Este diseño cumple el requerimiento de minimizar mensajes localizando la comunicación por proximidad geográfica.

### Alternativa considerada: servidor central separado

El diseño original tenía un proceso servidor central independiente que mantenía el estado global. Se reemplazó por elección de líder con Bully porque tiene la misma cantidad de mensajes en operación normal — un mensaje por evento al líder — pero agrega tolerancia a fallos: si el líder cae, las estaciones eligen uno nuevo automáticamente sin intervención manual. El servidor central era un punto único de falla sin mecanismo de recuperación.


---

## Cambios desde la primera entrega

Durante la implementación, algunos aspectos del diseño original evolucionaron. Se documentan acá los cambios de fondo; nombres de variables y campos de mensajes también cambiaron pero se omiten por ser detalles menores.

**Relojes de Lamport / sincronización offline:**
El cambio más significativo respecto al diseño original. Se proponía un mecanismo de `SyncEventos` con relojes de Lamport para reconciliar eventos de estaciones que volvían online, manteniendo un orden global consistente. Esto no se implementó: la complejidad de manejar eventos fuera de orden y la reconciliación de estados en conflicto superó el beneficio para el alcance del TP. En su lugar, al reconectarse una estación manda un `ActualizarEstado` con su snapshot actual al líder. Es una solución más simple que pierde consistencia ante conflictos offline simultáneos, pero cubre todos los casos del sistema en funcionamiento normal. Para manejar el caso donde el snapshot de la estación origen llega después de una devolución cross-station, el líder mantiene una cola `devoluciones_pendientes_lider`: si recibe una devolución pero todavía no tiene el alquiler en su caché, encola la bici y la procesa cuando llega el siguiente `ActualizarEstado` de esa estación.

**`BullyMsg`** absorbió todos los mensajes entre estaciones:
En el diseño original, la comunicación entre estaciones usaba mensajes separados según su propósito: disponibilidad, devoluciones cross-station, sincronización. En la implementación, todo se unificó en el enum BullyMsg, simplificando el ActorRed al tener un único punto de entrada y salida para toda la comunicación entre estaciones.

**`StdinActor` reemplazado por función async:**
El diseño modelaba el stdin como un actor con estado. En la implementación es una función async `escuchar_stdin` que corre en el hilo principal. La decisión fue pragmática: el stdin no necesita recibir mensajes ni mantener estado, solo leer y reenviar — un actor hubiera agregado complejidad sin beneficio. Además, los comandos disponibles son tres (`offline`, `online`, `bici_detectada <slot_id> <bici_id>`), no solo la detección de bici que describía el diseño original.

**Cola de pagos offline:**
El diseño original especificaba que el `ActorRed` debía encolar mensajes cuando no hay red. En la implementación, los mensajes a pagos se acumulan en `cola_pendiente` y se drenan al reconectarse — el cobro de una devolución offline no se pierde. Los mensajes Bully se descartan intencionalmente ya que al volver online se inicia una nueva elección de todas formas.

**`app` y `pagos`:**
El diseño original los describía a alto nivel. En la implementación, `pagos` es un actor actix que mantiene un `HashMap` de pre-autorizaciones con estado (`Pendiente` / `Confirmada`) y un timeout de 30 segundos por pre-autorización no confirmada. La `app` es más simple de lo especificado: no mantiene un struct `AlquilerActivo` con token y timestamp, sino solo el `bici_id` activo — es suficiente para identificar qué devolver.

---

## Ejecución

### Levantar el sistema

Abrir una terminal por proceso, en este orden:

**Flag de logger:** todos los procesos aceptan `-q` (quiet) para reducir el output a solo errores. Sin la flag se muestran también warnings e info.

**1. Servicio de pagos**
```bash
cargo run -p pagos
cargo run -p pagos -- -q   # solo errores
```

**2. Estaciones** (una terminal por estación)
```bash
cargo run -p estacion -- estacion/src/config/est_01.json
cargo run -p estacion -- estacion/src/config/est_02.json
cargo run -p estacion -- estacion/src/config/est_03.json
cargo run -p estacion -- estacion/src/config/est_04.json

# con quiet:
cargo run -p estacion -- estacion/src/config/est_01.json -q
```

La estación con el ID más alto asume el liderazgo inicial vía Bully.

**3. App de usuario**
```bash
# cargo run -p app -- <user_id> <latitud> <longitud>
cargo run -p app -- 1 0.0 0.0
cargo run -p app -- 1 0.0 0.0 -q   # solo errores
```

### Comandos disponibles por stdin en cada estación

| Comando | Descripción |
|---|---|
| `offline` | Simula pérdida de conectividad |
| `online` | Recupera la conectividad |
| `bici_detectada <slot_id> <bici_id>` | Simula una bici acercándose físicamente al slot |

### Opciones disponibles en la app

Una vez iniciada, la app muestra un menú interactivo:

| Opción | Descripción                                                                     |
|---|---------------------------------------------------------------------------------|
| `1` | Consultar disponibilidad de estaciones cercanas (luego pide latitud y longitud) |
| `2` | Alquilar una bici (solicita slot_id)                                            |
| `3` | Devolver la bici activa (solicita slot_id destino)                              |

### Correr los tests

```bash
cargo test
```

---
