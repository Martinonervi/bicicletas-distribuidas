use serde::Deserialize;
use tipos::{EstacionId, SlotId, BiciId};

#[derive(Deserialize)]
pub struct EstacionConfig {
    pub estacion_id: EstacionId,
    pub ubicacion: (f64, f64),
    pub puerto_app: u16,
    pub slots: Vec<SlotConfig>,
}

#[derive(Deserialize)]
pub struct SlotConfig {
    pub slot_id: SlotId,
    pub bici_id: BiciId,
}
