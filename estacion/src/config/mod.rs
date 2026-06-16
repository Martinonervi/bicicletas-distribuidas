use serde::Deserialize;
use tipos::{BiciId, EstacionId, SlotId};

/// Configuración completa de una estación leída desde JSON.
#[derive(Deserialize)]
pub struct EstacionConfig {
    /// Identificador único de esta estación.
    pub estacion_id: EstacionId,
    /// Coordenadas geográficas de la estación.
    pub ubicacion: (f64, f64),
    /// Puerto TCP donde escucha conexiones de la app.
    pub puerto_app: u16,
    /// Puerto TCP donde escucha conexiones de otras estaciones.
    pub puerto_estaciones: u16,
    /// Dirección del servicio de pagos.
    pub pagos_addr: String,
    /// Slots físicos de esta estación con sus bicis iniciales.
    pub slots: Vec<SlotConfig>,
    /// Otras estaciones conocidas en la red.
    pub estaciones: Vec<InfoEstacionConfig>,
}

/// Configuración de un slot físico de la estación.
#[derive(Deserialize)]
pub struct SlotConfig {
    /// Identificador del slot.
    pub slot_id: SlotId,
    /// Bici asignada a este slot en la configuración inicial.
    pub bici_id: BiciId,
}

/// Información de otra estación conocida en la red.
#[derive(Deserialize, Clone)]
pub struct InfoEstacionConfig {
    /// Identificador de la estación remota.
    pub estacion_id: EstacionId,
    /// Dirección TCP de la estación remota.
    pub addr: String,
}
