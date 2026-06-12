use serde::Deserialize;

// Mensajes que la app manda a la estación por TCP
#[derive(Deserialize, Debug)]
#[serde(tag = "tipo")]
pub enum MsgApp {
    SolicitarAlquiler { user_id: u32, slot_id: u32, bici_id: u32 },
    ConsultarDisponibilidad { ubicacion: (f64, f64) },
}
