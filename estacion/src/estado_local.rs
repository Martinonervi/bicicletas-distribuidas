use logger::Logger;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use tipos::{AlquilerId, BiciId, SlotId, UserId};

/// Resultado de leer el estado: alquileres activos y, opcionalmente, estado de slots.
type EstadoLeido = (
    HashMap<AlquilerId, AlquilerPersistido>,
    Option<HashMap<SlotId, Option<BiciId>>>,
);

/// Datos de un alquiler guardados en disco para sobrevivir reinicios.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AlquilerPersistido {
    /// Identificador del alquiler.
    pub id: AlquilerId,
    /// Usuario que realizó el alquiler.
    pub user_id: UserId,
    /// Bicicleta alquilada.
    pub bici_id: BiciId,
    /// Slot de origen del alquiler.
    pub slot_id: SlotId,
    /// Timestamp Unix del inicio del alquiler.
    pub inicio: u64,
    /// Token de preautorización de pagos, si existe.
    pub token_preauth: Option<String>,
}

/// Estructura completa que se serializa a disco con todo el estado de la estación.
#[derive(Serialize, Deserialize, Default)]
struct EstadoPersistido {
    alquileres: HashMap<AlquilerId, AlquilerPersistido>,
    slots: HashMap<SlotId, Option<BiciId>>,
}

/// Maneja la persistencia del estado de la estación en disco.
pub struct EstadoLocal {
    path: PathBuf,
    pub log_global: Arc<Logger>,
}

impl EstadoLocal {
    /// Crea una instancia apuntando al archivo de estado de la estación dada.
    ///
    /// # Argumentos
    /// - `estacion_id`: identificador de la estación, usado para el nombre del archivo.
    /// - 'log_global': logger global en estacion.
    ///
    /// # Retorna
    /// - [`EstadoLocal`]: manejador de persistencia para esa estación.
    pub fn new(estacion_id: u32, log_global: Arc<Logger>) -> Self {
        let path = PathBuf::from(format!("estacion/estado_est_{}.json", estacion_id));
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).ok();
        }
        Self { path, log_global }
    }

    /// Lee y deserializa el estado desde disco.
    ///
    /// # Retorna
    /// - [`EstadoPersistido`]: el estado leído, o uno vacío si el archivo no existe o es inválido.
    fn leer(&self) -> EstadoPersistido {
        let Ok(content) = fs::read_to_string(&self.path) else {
            return EstadoPersistido::default();
        };
        let Ok(estado) = serde_json::from_str(&content) else {
            return EstadoPersistido::default();
        };
        estado
    }

    /// Serializa y escribe el estado a disco, truncando el archivo previo.
    ///
    /// # Argumentos
    /// - `estado`: estado a persistir.
    fn escribir(&self, estado: &EstadoPersistido) {
        let Ok(json) = serde_json::to_string(estado) else {
            self.log_global.error("Error serializando estado");
            return;
        };
        let result = OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open(&self.path)
            .and_then(|mut f| f.write_all(json.as_bytes()));
        if let Err(e) = result {
            self.log_global.error(&format!(
                "Error escribiendo estado en {:?}: {}",
                self.path, e
            ));
        }
    }

    /// Lee el estado persistido y devuelve alquileres activos y estado de slots.
    ///
    /// # Retorna
    /// - [`EstadoLeido`]: tupla con los alquileres y, opcionalmente, el estado de slots
    ///   (`None` si no hay estado previo).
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

    /// Persiste un nuevo alquiler activo en disco.
    ///
    /// # Argumentos
    /// - `alquiler`: datos del alquiler a guardar.
    pub fn registrar_alquiler(&self, alquiler: AlquilerPersistido) {
        let mut estado = self.leer();
        estado.alquileres.insert(alquiler.id, alquiler);
        self.escribir(&estado);
    }

    /// Elimina el alquiler asociado a una bici del estado persistido.
    ///
    /// # Argumentos
    /// - `bici_id`: bici cuyo alquiler se quiere eliminar.
    pub fn eliminar_alquiler(&self, bici_id: BiciId) {
        let mut estado = self.leer();
        estado.alquileres.retain(|_, a| a.bici_id != bici_id);
        self.escribir(&estado);
    }

    /// Persiste el estado actual de los slots en disco.
    ///
    /// # Argumentos
    /// - `slots`: mapa de slot a bici (o `None` si está vacío).
    pub fn guardar_slots(&self, slots: &HashMap<SlotId, Option<BiciId>>) {
        let mut estado = self.leer();
        estado.slots = slots.clone();
        self.escribir(&estado);
    }
}
