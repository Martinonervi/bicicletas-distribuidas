use serde::Deserialize;
use tipos::{BiciId, EstacionId, SlotId};

#[derive(Deserialize)]
pub struct EstacionConfig {
    pub estacion_id: EstacionId,
    pub ubicacion: (f64, f64),
    pub puerto_app: u16,
    pub puerto_estaciones: u16,
    pub pagos_addr: String,
    pub slots: Vec<SlotConfig>,
    pub estaciones: Vec<InfoEstacionConfig>,
}

#[derive(Deserialize)]
pub struct SlotConfig {
    pub slot_id: SlotId,
    pub bici_id: BiciId,
}

#[derive(Deserialize, Clone)]
pub struct InfoEstacionConfig {
    pub estacion_id: EstacionId,
    pub addr: String,
}
