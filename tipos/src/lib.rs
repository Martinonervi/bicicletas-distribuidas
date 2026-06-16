use serde::{Deserialize, Serialize};

/// Identificador único de una estación.
pub type EstacionId = u32;
/// Identificador único de un slot dentro de una estación.
pub type SlotId = u32;
/// Identificador único de un alquiler.
pub type AlquilerId = u32;
/// Identificador único de una bicicleta.
pub type BiciId = u32;
/// Identificador único de un usuario.
pub type UserId = u32;

/// Rango de IDs de alquiler asignado a cada estación.
pub const ALQUILERES_POR_ESTACION: AlquilerId = 100;
/// Tiempo máximo de alquiler antes de aplicar penalidad (en segundos).
pub const TIMEOUT_ALQUILER_SECS: u64 = 3600;
/// Intervalo entre chequeos de alquileres vencidos (en segundos).
pub const INTERVALO_MONITOR_SECS: u64 = 60;
/// Tarifa por minuto de alquiler en pesos.
pub const TARIFA_POR_MINUTO: f64 = 1.0;
/// Monto fijo cobrado si el alquiler vence sin devolución.
pub const PENALIDAD_ROBO: f64 = 500.0;
/// Monto retenido en la tarjeta al iniciar un alquiler (preautorización).
pub const MONTO_PREAUTH: f64 = 100.0;

/// Mensajes que envía la app hacia la estación.
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "tipo")]
pub enum MsgApp {
    /// Solicita la disponibilidad de estaciones cercanas a una ubicación.
    ConsultarDisponibilidad { ubicacion: (f64, f64) },
    /// Solicita el alquiler de la bici en el slot indicado.
    SolicitarAlquiler { user_id: UserId, slot_id: SlotId },
    /// Devuelve la bici activa al slot indicado.
    DevolverBici {
        user_id: UserId,
        bici_id: BiciId,
        slot_id: SlotId,
    },
    /// Consulta si esta estación es líder.
    ConsultarRol,
}

/// Respuestas que envía la estación hacia la app.
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "tipo")]
pub enum RespEstacion {
    /// Alquiler confirmado exitosamente.
    AlquilerOk {
        bici_id: BiciId,
        token_preauth: String,
    },
    /// El alquiler fue rechazado.
    AlquilerError { motivo: String },
    /// Devolución procesada, incluye el monto cobrado.
    DevolucionOk { monto: f64 },
    /// Resultado de consulta de disponibilidad.
    DisponibilidadRes { estaciones: Vec<InfoEstacion> },
    /// Resultado de consulta de rol.
    RolRes {
        es_lider: bool,
        lider_id: Option<EstacionId>,
    },
}

/// Mensajes del algoritmo Bully intercambiados entre estaciones.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "tipo")]
pub enum BullyMsg {
    /// Inicia una elección de líder.
    Election { estacion_id: EstacionId },
    /// Respuesta a una elección indicando que hay un candidato mayor.
    Ok { estacion_id: EstacionId },
    /// Anuncia al nuevo líder.
    Coordinator { lider_id: EstacionId },
    /// Señal de vida del líder hacia los seguidores.
    Heartbeat { estacion_id: EstacionId },
    /// Actualiza el estado de una estación en el caché del líder.
    ActualizarEstado { info: InfoEstacion },
    /// Follower consulta disponibilidad al líder.
    ConsultarDisponibilidad { estacion_id: EstacionId },
    /// Líder responde con disponibilidad de todas las estaciones.
    RespDisponibilidad { estaciones: Vec<InfoEstacion> },
    /// Solicita al líder que procese la devolución de una bici cross-station.
    DevolverBiciRemota { bici_id: BiciId },
    /// Notifica a la estación origen que su alquiler fue cerrado remotamente.
    AlquilerCerrado { bici_id: BiciId, monto: f64 },
}

/// Estado de una estación compartido entre estaciones vía Bully.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct InfoEstacion {
    /// Identificador de la estación.
    pub station_id: EstacionId,
    /// Coordenadas geográficas de la estación.
    pub ubicacion: (f64, f64),
    /// Lista de slots con bici disponible para alquilar.
    pub bicis_disponibles: Vec<(SlotId, BiciId)>,
    /// Total de slots de la estación.
    pub total_slots: usize,
    /// Cantidad de slots libres para recibir devoluciones.
    pub slots_libres: usize,
    /// Alquileres activos: (bici_id, token, user_id, timestamp_inicio).
    pub alquileres_activos: Vec<(BiciId, Option<String>, UserId, u64)>,
}
