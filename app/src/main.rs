mod client;
use client::{Client, MsgApp, RespEstacion};
use serde::Deserialize;
use std::net::SocketAddr;

#[derive(Deserialize)]
struct InfoEstacionCfg {
    estacion_id: u32,
    addr: SocketAddr,
    ubicacion: (f64, f64),
}

fn cargar_estaciones() -> Vec<InfoEstacionCfg> {
    let json = std::fs::read_to_string("app/estaciones.json")
        .or_else(|_| std::fs::read_to_string("estaciones.json"))
        .unwrap_or_else(|_| panic!("No se pudo encontrar estaciones.json ni app/estaciones.json"));
    serde_json::from_str(&json).unwrap()
}

fn cargar_n_mas_cercanas(estaciones: Vec<InfoEstacionCfg>, ubicacion: (f64, f64), n: usize) -> Vec<InfoEstacionCfg> {
    let mut con_dist: Vec<(f64, InfoEstacionCfg)> = estaciones
        .into_iter()
        .map(|e| (distancia(e.ubicacion, ubicacion), e))
        .collect();
    con_dist.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    con_dist.into_iter().take(n).map(|(_, e)| e).collect()
}

fn distancia(a: (f64, f64), b: (f64, f64)) -> f64 {
    let dx = a.0 - b.0;
    let dy = a.1 - b.1;
    (dx * dx + dy * dy).sqrt()
}

use tokio::sync::mpsc;
use std::sync::{Arc, Mutex};

type AlquilerState = Option<(u32, Option<String>, String)>;

async fn reconectar(estaciones: &[InfoEstacionCfg], idx: &mut usize) -> Option<Client> {
    while *idx < estaciones.len() {
        let e = &estaciones[*idx];
        println!("Conectando a estación {}...", e.estacion_id);
        match Client::conectar(e.addr).await {
            Ok(c) => { println!("Conectado."); return Some(c); }
            Err(_) => { println!("Estación no disponible. Probando con otra..."); *idx += 1; }
        }
    }
    None
}

fn leer_linea() -> String {
    let mut input = String::new();
    std::io::stdin().read_line(&mut input).unwrap();
    input.trim().to_string()
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let user_id: u32 = args[1].parse().unwrap();
    let lat: f64 = args[2].parse().unwrap();
    let lon: f64 = args[3].parse().unwrap();

    let estaciones = cargar_estaciones();
    let n = estaciones.len();
    let estaciones_ordenadas = cargar_n_mas_cercanas(estaciones, (lat, lon), n);

    let alquiler_activo: Arc<Mutex<AlquilerState>> = Arc::new(Mutex::new(None));
    let ubicacion_actual: Arc<Mutex<(f64, f64)>> = Arc::new(Mutex::new((lat, lon)));
    let (tx_cmd, mut rx_cmd) = mpsc::channel::<MsgApp>(32);

    let alquiler_clone = alquiler_activo.clone();
    let ubicacion_clone = ubicacion_actual.clone();
    
    tokio::spawn(async move {
        let mut current_idx = 0;
        loop {
            let Some(mut client) = reconectar(&estaciones_ordenadas, &mut current_idx).await else {
                println!("\nNo hay estaciones disponibles. Saliendo...");
                std::process::exit(1);
            };

            loop {
                tokio::select! {
                    resp_res = client.recibir() => {
                        match resp_res {
                            Ok(resp) => {
                                match resp {
                                    RespEstacion::DisponibilidadRes { mut estaciones } => {
                                        let ub = *ubicacion_clone.lock().unwrap();
                                        estaciones.sort_by(|a, b| {
                                            distancia(a.ubicacion, ub)
                                                .partial_cmp(&distancia(b.ubicacion, ub))
                                                .unwrap()
                                        });
                                        println!("\n--- DISPONIBILIDAD ---");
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
                                        println!("----------------------");
                                        print!("> Elija una opción: ");
                                        use std::io::Write;
                                        std::io::stdout().flush().unwrap();
                                    }
                                    RespEstacion::AlquilerOk { bici_id, token_preauth, inicio } => {
                                        println!("\n✅ Alquiler confirmado. Bici: {} | Inicio: {}", bici_id, inicio);
                                        *alquiler_clone.lock().unwrap() = Some((bici_id, Some(token_preauth), inicio));
                                        print!("> Elija una opción: ");
                                        use std::io::Write;
                                        std::io::stdout().flush().unwrap();
                                    }
                                    RespEstacion::AlquilerError { motivo } => {
                                        println!("\n❌ Error: {}", motivo);
                                        print!("> Elija una opción: ");
                                        use std::io::Write;
                                        std::io::stdout().flush().unwrap();
                                    }
                                    RespEstacion::DevolucionOk { monto } => {
                                        println!("\n✅ Devolución ok. Monto cobrado: ${:.2}", monto);
                                        *alquiler_clone.lock().unwrap() = None;
                                        print!("> Elija una opción: ");
                                        use std::io::Write;
                                        std::io::stdout().flush().unwrap();
                                    }
                                }
                            }
                            Err(_) => {
                                println!("\n⚠ Conexión perdida. Reconectando...");
                                current_idx += 1;
                                break;
                            }
                        }
                    }
                    cmd_opt = rx_cmd.recv() => {
                        if let Some(cmd) = cmd_opt {
                            if let Err(_) = client.enviar(&cmd).await {
                                 println!("\n⚠ Error enviando comando. Reconectando...");
                                 current_idx += 1;
                                 break;
                            }
                        } else {
                            return; 
                        }
                    }
                }
            }
        }
    });

    let stdin_task = tokio::task::spawn_blocking(move || {
        loop {
            println!("\n1. Consultar disponibilidad");
            println!("2. Solicitar alquiler");
            println!("3. Devolver bici");
            print!("> Elija una opción: ");
            use std::io::Write;
            std::io::stdout().flush().unwrap();

            match leer_linea().as_str() {
                "1" => {
                    print!("Ingrese latitud: ");
                    std::io::stdout().flush().unwrap();
                    let lat: f64 = leer_linea().parse().unwrap();
                    print!("Ingrese longitud: ");
                    std::io::stdout().flush().unwrap();
                    let lon: f64 = leer_linea().parse().unwrap();
                    *ubicacion_actual.lock().unwrap() = (lat, lon);
                    let msg = MsgApp::ConsultarDisponibilidad { ubicacion: (lat, lon) };
                    if tx_cmd.blocking_send(msg).is_err() { break; }
                }
                "2" => {
                    if alquiler_activo.lock().unwrap().is_some() {
                        println!("Ya tenés un alquiler activo.");
                        continue;
                    }
                    print!("> Ingrese slot_id: ");
                    std::io::stdout().flush().unwrap();
                    let slot_id: u32 = leer_linea().parse().unwrap();
                    let msg = MsgApp::SolicitarAlquiler { user_id, slot_id };
                    if tx_cmd.blocking_send(msg).is_err() { break; }
                }
                "3" => {
                    let locked = alquiler_activo.lock().unwrap();
                    if let Some((bici_id, token_preauth, inicio)) = locked.as_ref() {
                        print!("> Ingrese slot_id donde dejás la bici: ");
                        use std::io::Write;
                        std::io::stdout().flush().unwrap();
                        drop(locked);
                        let slot_id: u32 = leer_linea().parse().unwrap();
                        let locked = alquiler_activo.lock().unwrap();
                        if let Some((bici_id, token_preauth, inicio)) = locked.as_ref() {
                            let msg = MsgApp::DevolverBici { user_id, bici_id: *bici_id, slot_id, inicio: inicio.clone(), token_preauth: token_preauth.clone() };
                            drop(locked);
                            if tx_cmd.blocking_send(msg).is_err() { break; } }
                    } else {
                        println!("No tenés un alquiler activo.");
                    }
                }
                _ => println!("Opción inválida."),
            }
        }
    });

    let _ = stdin_task.await;
}
