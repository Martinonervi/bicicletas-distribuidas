use crate::AlquilerState;
use crate::client::{Client, MsgApp, RespEstacion};
use crate::config::{InfoEstacionCfg, distancia};
use logger::Logger;
use std::io::Write;
use std::sync::{Arc, Mutex};
use tipos::{BiciId, SlotId};
use tokio::sync::mpsc;

/// Intenta conectarse a las estaciones en orden a partir del índice dado.
///
/// # Argumentos
/// - `estaciones`: lista de estaciones candidatas, ya ordenadas por cercanía.
/// - `idx`: índice de inicio; se avanza por cada estación que falla.
/// - 'log_global': logger global en app.
///
/// # Retorna
/// - [`Client`]: cliente conectado a la primera estación disponible.
/// - [`None`]: si ninguna estación respondió.
pub async fn reconectar(
    estaciones: &[InfoEstacionCfg],
    idx: &mut usize,
    log_global: Arc<Logger>,
) -> Option<Client> {
    while *idx < estaciones.len() {
        let e = &estaciones[*idx];
        log_global.info(&format!(
            "Conectando a estación {} en {}...",
            e.estacion_id, e.addr
        ));
        match Client::conectar(e.addr).await {
            Ok(c) => {
                log_global.info(&format!(
                    "Conectado exitosamente a la estación {}.",
                    e.estacion_id
                ));
                return Some(c);
            }
            Err(_) => {
                log_global.error(&format!(
                    "Estación {} no disponible. Probando alternativa...",
                    e.estacion_id
                ));
                *idx += 1;
            }
        }
    }
    None
}

/// Bucle principal de red de la app: envía comandos del usuario y procesa respuestas
/// de la estación, reconectando ante caídas.
///
/// # Argumentos
/// - `estaciones_ordenadas`: estaciones disponibles ordenadas por cercanía.
/// - `current_idx`: índice de la estación a la que se está conectado.
/// - `client`: cliente TCP activo.
/// - `alquiler_activo`: estado compartido del alquiler en curso.
/// - `ubicacion_actual`: ubicación compartida del usuario.
/// - `rx_cmd`: canal por el que llegan los comandos de la interfaz.
/// - 'log_global': logger global en app.
pub async fn run_network_loop(
    estaciones_ordenadas: Vec<InfoEstacionCfg>,
    mut current_idx: usize,
    mut client: Client,
    alquiler_activo: Arc<Mutex<AlquilerState>>,
    ubicacion_actual: Arc<Mutex<(f64, f64)>>,
    mut rx_cmd: mpsc::Receiver<MsgApp>,
    log_global: Arc<Logger>,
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
                                        println!("  Estación {} ({:.1} km) — slots libres: {}", e.station_id, dist, e.slots_libres);
                                        let bicis_map: std::collections::HashMap<SlotId, BiciId> = bicis_ord.iter().cloned().collect();
                                        let todos: Vec<SlotId> = (1..=(e.total_slots as u32)).collect();
                                        for chunk in todos.chunks(5) {
                                            let linea: Vec<String> = chunk.iter()
                                                .map(|slot_id| match bicis_map.get(slot_id) {
                                                    Some(bici_id) => format!("[slot {:>2}: bici {:>2}]", slot_id, bici_id),
                                                    None => format!("[slot {:>2}:  libre  ]", slot_id),
                                                })
                                                .collect();
                                            println!("    {}", linea.join("  "));
                                        }
                                    }
                                    println!("------------------------------------");
                                    print!("> Elija una opción: ");
                                    let _ = std::io::stdout().flush();
                                }
                                RespEstacion::AlquilerOk { bici_id, .. } => {
                                    println!("Alquiler confirmado. Bici: {}", bici_id);
                                    if let Ok(mut guard) = alquiler_activo.lock() {
                                        *guard = Some(bici_id);
                                    }
                                    print!("> Elija una opción: ");
                                    let _ = std::io::stdout().flush();
                                }
                                RespEstacion::AlquilerError { motivo } => {
                                    log_global.error_ln(&format!("Error de Alquiler: {}", motivo));
                                    print!("\n> Elija una opción: ");
                                    let _ = std::io::stdout().flush();
                                }
                                RespEstacion::DevolucionOk { monto } => {
                                    println!("Devolución procesada. Monto debitado: ${:.2}", monto);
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
                            log_global.warning_ln("Conexión perdida con el nodo. Buscando fallback/reconexión...");
                            current_idx += 1;
                            break;
                        }
                    }
                }
                cmd_opt = rx_cmd.recv() => {
                    if let Some(cmd) = cmd_opt {
                        if client.enviar(&cmd).await.is_err() {
                             log_global.error("Error al transmitir comando de red. Reconectando...");
                            current_idx += 1;
                            break;
                        }
                    } else {
                        return;
                    }
                }
            }
        }

        let Some(next_client) =
            reconectar(&estaciones_ordenadas, &mut current_idx, log_global.clone()).await
        else {
            log_global
                .error_ln("Error crítico: No hay estaciones disponibles en la red. Saliendo...");
            std::process::exit(1);
        };
        client = next_client;
    }
}
