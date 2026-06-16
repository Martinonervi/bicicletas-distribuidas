use serde::Deserialize;
use std::net::SocketAddr;

#[derive(Deserialize, Clone, Debug)]
pub struct InfoEstacionCfg {
    pub estacion_id: u32,
    pub addr: SocketAddr,
    pub ubicacion: (f64, f64),
}

pub fn cargar_estaciones() -> Result<Vec<InfoEstacionCfg>, String> {
    let json = match std::fs::read_to_string("app/estaciones.json")
        .or_else(|_| std::fs::read_to_string("estaciones.json"))
    {
        Ok(j) => j,
        Err(_) => return Err("No se pudo encontrar estaciones.json ni app/estaciones.json".to_string()),
    };
    match serde_json::from_str(&json) {
        Ok(v) => Ok(v),
        Err(e) => Err(format!("error parseando estaciones.json: {}", e)),
    }
}

pub fn cargar_n_mas_cercanas(
    estaciones: Vec<InfoEstacionCfg>,
    ubicacion: (f64, f64),
    n: usize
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

pub fn distancia(a: (f64, f64), b: (f64, f64)) -> f64 {
    let dx = a.0 - b.0;
    let dy = a.1 - b.1;
    (dx * dx + dy * dy).sqrt()
}