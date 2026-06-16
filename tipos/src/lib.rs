use serde::{Deserialize, Serialize};

pub type EstacionId = u32;
pub type SlotId = u32;
pub type AlquilerId = u32;
pub type BiciId = u32;
pub type UserId = u32;

pub const ALQUILERES_POR_ESTACION: AlquilerId = 100;
pub const TIMEOUT_ALQUILER_SECS: u64 = 10; //3600; // 1 hora
pub const INTERVALO_MONITOR_SECS: u64 = 5; // chequeo cada 1 minuto
pub const TARIFA_POR_MINUTO: f64 = 1.0; // $1 por minuto
pub const PENALIDAD_ROBO: f64 = 500.0; // monto fijo si vence el alquiler
pub const MONTO_PREAUTH: f64 = 100.0; // hold en tarjeta al iniciar alquiler

// app serializa y manda
// estacion (actorConexion) deserializa y manda a coordinador
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "tipo")]
pub enum MsgApp {
    ConsultarDisponibilidad { ubicacion: (f64, f64) },
    SolicitarAlquiler { user_id: UserId, slot_id: SlotId },
    DevolverBici { user_id: UserId, bici_id: BiciId, slot_id: SlotId, token_preauth: Option<String> },
    ConsultarRol,
}

//estacion (actorConexion) manda, app recibe
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "tipo")]
pub enum RespEstacion {
    AlquilerOk { bici_id: BiciId, token_preauth: String },
    AlquilerError { motivo: String },
    DevolucionOk { monto: f64 },
    DisponibilidadRes { estaciones: Vec<InfoEstacion> },
    RolRes { es_lider: bool, lider_id: Option<EstacionId> },
}

// msjs entre estaciones
// coordinador lo manda por actorRed.
// tarea async en el main lo recibe y se lo pasa al coordinador
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "tipo")]
pub enum BullyMsg {
    Election { estacion_id: EstacionId },
    Ok { estacion_id: EstacionId },
    Coordinator { lider_id: EstacionId },
    Heartbeat { estacion_id: EstacionId },
    ActualizarEstado { info: InfoEstacion },
    ConsultarDisponibilidad { estacion_id: EstacionId },
    RespDisponibilidad { estaciones: Vec<InfoEstacion> },
    DevolverBiciRemota { bici_id: BiciId },
    AlquilerCerrado { bici_id: BiciId, monto: f64 },
}


//lo usan BullyMsg y DisponibilidadRes
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct InfoEstacion {
    pub station_id: EstacionId,
    pub ubicacion: (f64, f64),
    pub bicis_disponibles: Vec<(SlotId, BiciId)>,
    pub slots_libres: usize,
    pub alquileres_activos: Vec<(BiciId, Option<String>, UserId, u64)>, // (bici_id, token, user_id, timestamp_inicio)
}
