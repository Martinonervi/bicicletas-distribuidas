use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use serde::{Deserialize, Serialize};
use tipos::{AlquilerId, BiciId, SlotId, UserId};

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AlquilerPersistido {
    pub id: AlquilerId,
    pub user_id: UserId,
    pub bici_id: BiciId,
    pub slot_id: SlotId,
    pub inicio: u64,
    pub fin: Option<u64>,
    pub monto: Option<f64>,
    pub token_preauth: Option<String>,
    pub lamport: u64,
    pub sincronizado: bool,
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
            let empty: HashMap<AlquilerId, AlquilerPersistido> = HashMap::new();
            let json = serde_json::to_string(&empty).unwrap();
            file.write_all(json.as_bytes()).unwrap();
        }
        Self { path }
    }

    pub fn leer_alquileres(&self) -> HashMap<AlquilerId, AlquilerPersistido> {
        let content = fs::read_to_string(&self.path).unwrap_or_else(|_| "{}".to_string());
        serde_json::from_str(&content).unwrap_or_default()
    }

    fn escribir_alquileres(&self, alquileres: &HashMap<AlquilerId, AlquilerPersistido>) {
        let json = serde_json::to_string(alquileres).unwrap();
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&self.path)
            .unwrap();
        file.write_all(json.as_bytes()).unwrap();
    }

    pub fn obtener_lamport_maximo(&self) -> u64 {
        self.leer_alquileres()
            .values()
            .map(|a| a.lamport)
            .max()
            .unwrap_or(0)
    }

    pub fn registrar_alquiler(&self, alquiler: AlquilerPersistido) {
        let mut alquileres = self.leer_alquileres();
        alquileres.insert(alquiler.id, alquiler);
        self.escribir_alquileres(&alquileres);
    }

    pub fn cerrar_alquiler(&self, bici_id: BiciId, fin: u64, monto: f64, nuevo_lamport: u64) {
        let mut alquileres = self.leer_alquileres();
        // Buscar el alquiler activo para esta bici
        if let Some(alquiler) = alquileres.values_mut().find(|a| a.bici_id == bici_id && a.fin.is_none()) {
            alquiler.fin = Some(fin);
            alquiler.monto = Some(monto);
            alquiler.lamport = nuevo_lamport;
            alquiler.sincronizado = false; // Requiere nueva sincro
        }
        self.escribir_alquileres(&alquileres);
    }
}
