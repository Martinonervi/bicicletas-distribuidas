use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use tipos::{AlquilerId, BiciId, SlotId, UserId};
type EstadoLeido = (HashMap<AlquilerId, AlquilerPersistido>, Option<HashMap<SlotId, Option<BiciId>>>);

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AlquilerPersistido {
    pub id: AlquilerId,
    pub user_id: UserId,
    pub bici_id: BiciId,
    pub slot_id: SlotId,
    pub inicio: u64,
    pub token_preauth: Option<String>,
}

#[derive(Serialize, Deserialize, Default)]
struct EstadoPersistido {
    alquileres: HashMap<AlquilerId, AlquilerPersistido>,
    slots: HashMap<SlotId, Option<BiciId>>,
}

pub struct EstadoLocal {
    path: PathBuf,
}

impl EstadoLocal {
    pub fn new(estacion_id: u32) -> Self {
        let path = PathBuf::from(format!("estacion/estado_est_{}.json", estacion_id));
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).ok();
        }
        Self { path }
    }

    fn leer(&self) -> EstadoPersistido {
        let Ok(content) = fs::read_to_string(&self.path) else {
            return EstadoPersistido::default();
        };
        let Ok(estado) = serde_json::from_str(&content) else {
            return EstadoPersistido::default();
        };
        estado
    }

    fn escribir(&self, estado: &EstadoPersistido) {
        let Ok(json) = serde_json::to_string(estado) else {
            eprintln!("Error serializando estado");
            return;
        };
        let result = OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open(&self.path)
            .and_then(|mut f| f.write_all(json.as_bytes()));
        if let Err(e) = result {
            eprintln!("Error escribiendo estado en {:?}: {}", self.path, e);
        }
    }

    pub fn leer_estado(&self) -> EstadoLeido {
        if !self.path.exists() {
            return (HashMap::new(), None);
        }
        let estado = self.leer();
        let slots = if estado.slots.is_empty() {
            None
        } else {
            Some(estado.slots)
        };
        (estado.alquileres, slots)
    }

    pub fn registrar_alquiler(&self, alquiler: AlquilerPersistido) {
        let mut estado = self.leer();
        estado.alquileres.insert(alquiler.id, alquiler);
        self.escribir(&estado);
    }

    pub fn eliminar_alquiler(&self, bici_id: BiciId) {
        let mut estado = self.leer();
        estado.alquileres.retain(|_, a| a.bici_id != bici_id);
        self.escribir(&estado);
    }

    pub fn guardar_slots(&self, slots: &HashMap<SlotId, Option<BiciId>>) {
        let mut estado = self.leer();
        estado.slots = slots.clone();
        self.escribir(&estado);
    }
}
