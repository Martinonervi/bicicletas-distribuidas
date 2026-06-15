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
        let content = fs::read_to_string(&self.path).unwrap_or_default();
        serde_json::from_str(&content).unwrap_or_default()
    }

    fn escribir(&self, estado: &EstadoPersistido) {
        let json = serde_json::to_string(estado).unwrap();
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open(&self.path)
            .unwrap();
        file.write_all(json.as_bytes()).unwrap();
    }

    /// Devuelve los alquileres activos (sin fin) y los slots persistidos.
    /// Si el archivo no existía, slots será None (primera vez).
    pub fn leer_estado(&self) -> (HashMap<AlquilerId, AlquilerPersistido>, Option<HashMap<SlotId, Option<BiciId>>>) {
        if !self.path.exists() {
            return (HashMap::new(), None);
        }
        let estado = self.leer();
        let slots = if estado.slots.is_empty() { None } else { Some(estado.slots) };
        (estado.alquileres, slots)
    }

    pub fn obtener_lamport_maximo(&self) -> u64 {
        self.leer().alquileres.values().map(|a| a.lamport).max().unwrap_or(0)
    }

    pub fn registrar_alquiler(&self, alquiler: AlquilerPersistido) {
        let mut estado = self.leer();
        estado.alquileres.insert(alquiler.id, alquiler);
        self.escribir(&estado);
    }

    pub fn cerrar_alquiler(&self, bici_id: BiciId, fin: u64, monto: f64, nuevo_lamport: u64) {
        let mut estado = self.leer();
        if let Some(alquiler) = estado.alquileres.values_mut().find(|a| a.bici_id == bici_id && a.fin.is_none()) {
            alquiler.fin = Some(fin);
            alquiler.monto = Some(monto);
            alquiler.lamport = nuevo_lamport;
            alquiler.sincronizado = false;
        }
        self.escribir(&estado);
    }

    pub fn guardar_slots(&self, slots: &HashMap<SlotId, Option<BiciId>>) {
        let mut estado = self.leer();
        estado.slots = slots.clone();
        self.escribir(&estado);
    }
}
