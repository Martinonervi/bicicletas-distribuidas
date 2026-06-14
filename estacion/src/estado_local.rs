use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use serde::{Deserialize, Serialize};
use tipos::{BiciId, UserId};

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AlquilerPersistido {
    pub bici_id: BiciId,
    pub user_id: UserId,
    pub token: Option<String>,
    pub timestamp_inicio: u64,
}

pub struct EstadoLocal {
    path: PathBuf,
}

impl EstadoLocal {
    pub fn new(estacion_id: u32) -> Self {
        let path = PathBuf::from(format!("estacion/estado_est_{}.json", estacion_id));
        if !path.exists() {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .open(&path)
                .unwrap();
            let empty: HashMap<BiciId, AlquilerPersistido> = HashMap::new();
            let json = serde_json::to_string(&empty).unwrap();
            file.write_all(json.as_bytes()).unwrap();
        }
        Self { path }
    }

    pub fn leer_alquileres(&self) -> HashMap<BiciId, AlquilerPersistido> {
        let content = fs::read_to_string(&self.path).unwrap_or_else(|_| "{}".to_string());
        serde_json::from_str(&content).unwrap_or_default()
    }

    fn escribir_alquileres(&self, alquileres: &HashMap<BiciId, AlquilerPersistido>) {
        let json = serde_json::to_string(alquileres).unwrap();
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&self.path)
            .unwrap();
        file.write_all(json.as_bytes()).unwrap();
    }

    pub fn registrar_alquiler(&self, alquiler: AlquilerPersistido) {
        let mut alquileres = self.leer_alquileres();
        alquileres.insert(alquiler.bici_id, alquiler);
        self.escribir_alquileres(&alquileres);
    }

    pub fn cerrar_alquiler(&self, bici_id: BiciId) {
        let mut alquileres = self.leer_alquileres();
        alquileres.remove(&bici_id);
        self.escribir_alquileres(&alquileres);
    }
}
