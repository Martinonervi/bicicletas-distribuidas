use serde::Deserialize;
use std::net::SocketAddr;

/// Información de una estación leída desde el archivo de configuración de la app.
#[derive(Deserialize, Clone, Debug)]
pub struct InfoEstacionCfg {
    /// Identificador de la estación.
    pub estacion_id: u32,
    /// Dirección TCP de la estación.
    pub addr: SocketAddr,
    /// Coordenadas geográficas de la estación.
    pub ubicacion: (f64, f64),
}

/// Carga la lista de estaciones desde `app/estaciones.json` o `estaciones.json`.
///
/// # Retorna
/// - [`Vec<InfoEstacionCfg>`]: estaciones leídas del archivo.
///
/// # Errores
/// - [`String`]: si ninguno de los archivos existe o si el JSON es inválido.
pub fn cargar_estaciones() -> Result<Vec<InfoEstacionCfg>, String> {
    let json = match std::fs::read_to_string("app/estaciones.json")
        .or_else(|_| std::fs::read_to_string("estaciones.json"))
    {
        Ok(j) => j,
        Err(_) => {
            return Err("No se pudo encontrar estaciones.json ni app/estaciones.json".to_string());
        }
    };
    match serde_json::from_str(&json) {
        Ok(v) => Ok(v),
        Err(e) => Err(format!("error parseando estaciones.json: {}", e)),
    }
}

/// Ordena las estaciones por distancia a la ubicación dada y devuelve las `n` más cercanas.
///
/// # Argumentos
/// - `estaciones`: lista de estaciones a ordenar.
/// - `ubicacion`: punto de referencia para calcular distancias.
/// - `n`: cantidad de estaciones a retornar.
///
/// # Retorna
/// - [`Vec<InfoEstacionCfg>`]: las `n` estaciones más cercanas, ordenadas por distancia.
pub fn cargar_n_mas_cercanas(
    estaciones: Vec<InfoEstacionCfg>,
    ubicacion: (f64, f64),
    n: usize,
) -> Vec<InfoEstacionCfg> {
    let mut con_dist: Vec<(f64, InfoEstacionCfg)> = estaciones
        .into_iter()
        .map(|e| (distancia(e.ubicacion, ubicacion), e))
        .collect();

    con_dist.sort_by(|a, b| match a.0.partial_cmp(&b.0) {
        Some(ord) => ord,
        None => std::cmp::Ordering::Equal,
    });
    con_dist.into_iter().take(n).map(|(_, e)| e).collect()
}

/// Calcula la distancia euclídea entre dos coordenadas.
///
/// # Argumentos
/// - `a`: primera coordenada.
/// - `b`: segunda coordenada.
///
/// # Retorna
/// - [`f64`]: distancia entre ambos puntos.
pub fn distancia(a: (f64, f64), b: (f64, f64)) -> f64 {
    let dx = a.0 - b.0;
    let dy = a.1 - b.1;
    (dx * dx + dy * dy).sqrt()
}
