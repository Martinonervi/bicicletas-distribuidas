use crate::client::{Client, MsgApp, RespEstacion};
use crate::config::{distancia, InfoEstacionCfg};
use crate::AlquilerState;
use std::sync::{Arc, Mutex};
use std::io::Write;
use tokio::sync::mpsc;

pub async fn reconectar(estaciones: &[InfoEstacionCfg], idx: &mut usize) -> Option<Client> {
    while *idx < estaciones.len() {
        let e = &estaciones[*idx];
        println!("Conectando a estación {} en {}...", e.estacion_id, e.addr);
        match Client::conectar(e.addr).await {
            Ok(c) => {
                println!("Conectado exitosamente a la estación {}.", e.estacion_id);
                return Some(c);
            }
            Err(_) => {
                println!("Estación {} no disponible. Probando alternativa...", e.estacion_id);
                *idx += 1;
            }
        }
    }
    None
}

pub async fn run_network_loop(
    estaciones_ordenadas: Vec<InfoEstacionCfg>,
    mut current_idx: usize,
    mut client: Client,
    alquiler_activo: Arc<Mutex<AlquilerState>>,
    ubicacion_actual: Arc<Mutex<(f64, f64)>>,
    mut rx_cmd: mpsc::Receiver<MsgApp>,
) {
    loop {
        loop {
            tokio::select! {
                resp_res = client.recibir() => {
                    match resp_res {
                        Ok(resp) => {
                            match resp {
                                RespEstacion::DisponibilidadRes { mut estaciones } => {
                                    let ub = match ubicacion_actual.lock() {
                                        Ok(g) => *g,
                                        Err(_) => continue,
                                    };
                                    estaciones.sort_by(|a, b| {
                                        match distancia(a.ubicacion, ub)
                                            .partial_cmp(&distancia(b.ubicacion, ub))
                                        {
                                            Some(ord) => ord,
                                            None => std::cmp::Ordering::Equal,
                                        }
                                    });
                                    println!("\n--- DISPONIBILIDAD DE ESTACIONES ---");
                                    for e in &estaciones {
                                        let dist = distancia(e.ubicacion, ub);
                                        let mut bicis_ord = e.bicis_disponibles.clone();
                                        bicis_ord.sort_by_key(|(slot_id, _)| *slot_id);
                                        let bicis: Vec<String> = bicis_ord.iter()
                                            .map(|(slot_id, bici_id)| format!("[slot {}: bici {}]", slot_id, bici_id))
                                            .collect();
                                        let bicis_str = if bicis.is_empty() { "sin bicis".to_string() } else { bicis.join(" ") };
                                        println!("  Estación {} ({:.1} km) — {} | slots libres: {}", e.station_id, dist, bicis_str, e.slots_libres);
                                    }
                                    println!("------------------------------------");
                                    print!("> Elija una opción: ");
                                    let _ = std::io::stdout().flush();
                                }
                                RespEstacion::AlquilerOk { bici_id, .. } => {
                                    println!("\nAlquiler confirmado. Bici: {}", bici_id);
                                    if let Ok(mut guard) = alquiler_activo.lock() {
                                        *guard = Some(bici_id);
                                    }
                                    print!("> Elija una opción: ");
                                    let _ = std::io::stdout().flush();
                                }
                                RespEstacion::AlquilerError { motivo } => {
                                    println!("\nError de Alquiler: {}", motivo);
                                    print!("> Elija una opción: ");
                                    let _ = std::io::stdout().flush();
                                }
                                RespEstacion::DevolucionOk { monto } => {
                                    println!("\nDevolución procesada. Monto debitado: ${:.2}", monto);
                                    if let Ok(mut guard) = alquiler_activo.lock() {
                                        *guard = None;
                                    }
                                    print!("> Elija una opción: ");
                                    let _ = std::io::stdout().flush();
                                }
                                RespEstacion::RolRes { .. } => {}
                            }
                        }
                        Err(_) => {
                            println!("\nConexión perdida con el nodo. Buscando fallback/reconexión...");
                            current_idx += 1;
                            break;
                        }
                    }
                }
                cmd_opt = rx_cmd.recv() => {
                    if let Some(cmd) = cmd_opt {
                        if client.enviar(&cmd).await.is_err() {
                            println!("\nError al transmitir comando de red. Reconectando...");
                            current_idx += 1;
                            break;
                        }
                    } else {
                        return;
                    }
                }
            }
        }

        let Some(next_client) = reconectar(&estaciones_ordenadas, &mut current_idx).await else {
            println!("\nError crítico: No hay estaciones disponibles en la red. Saliendo...");
            std::process::exit(1);
        };
        client = next_client;
    }
}