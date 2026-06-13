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
    let json = std::fs::read_to_string("estaciones.json").unwrap();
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

async fn enviar_con_retry(
    client: &mut Client,
    msg: &MsgApp,
    estaciones: &[InfoEstacionCfg],
    idx: &mut usize,
) -> Option<RespEstacion> {
    loop {
        match client.enviar(msg).await {
            Ok(resp) => return Some(resp),
            Err(_) => {
                println!("Estación caída. Reconectando...");
                *idx += 1;
                *client = reconectar(estaciones, idx).await?;
            }
        }
    }
}

fn leer_linea() -> String {
    use std::io::Write;
    std::io::stdout().flush().unwrap();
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

    let mut current_idx = 0;
    let mut client = reconectar(&estaciones_ordenadas, &mut current_idx).await
        .expect("No hay estaciones disponibles.");

    // (bici_id, token_preauth, inicio)
    let mut alquiler_activo: Option<(u32, Option<String>, String)> = None;

    loop {
        println!("\n1. Consultar disponibilidad");
        println!("2. Solicitar alquiler");
        println!("3. Devolver bici");
        print!("> Elija una opción: ");

        match leer_linea().as_str() {
            "1" => {
                print!("Ingrese latitud: ");
                let lat: f64 = leer_linea().parse().unwrap();
                print!("Ingrese longitud: ");
                let lon: f64 = leer_linea().parse().unwrap();
                let msg = MsgApp::ConsultarDisponibilidad { ubicacion: (lat, lon) };
                match enviar_con_retry(&mut client, &msg, &estaciones_ordenadas, &mut current_idx).await {
                    Some(RespEstacion::DisponibilidadRes { estaciones }) => {
                        for e in estaciones {
                            println!("  [{}] bicis: {:?} | slots libres: {}", e.station_id, e.bicis_disponibles, e.slots_libres);
                        }
                    }
                    None => println!("No hay estaciones disponibles."),
                    _ => {}
                }
            }
            "2" => {
                if alquiler_activo.is_some() {
                    println!("Ya tenés un alquiler activo.");
                    continue;
                }
                print!("> Ingrese bici_id: ");
                let bici_id: u32 = leer_linea().parse().unwrap();
                print!("> Ingrese slot_id: ");
                let slot_id: u32 = leer_linea().parse().unwrap();
                let msg = MsgApp::SolicitarAlquiler { user_id, bici_id, slot_id };
                match enviar_con_retry(&mut client, &msg, &estaciones_ordenadas, &mut current_idx).await {
                    Some(RespEstacion::AlquilerOk { bici_id, token_preauth, inicio }) => {
                        println!("Alquiler confirmado. Bici: {} | Inicio: {}", bici_id, inicio);
                        alquiler_activo = Some((bici_id, Some(token_preauth), inicio));
                    }
                    Some(RespEstacion::AlquilerError { motivo }) => println!("Error: {}", motivo),
                    None => println!("No hay estaciones disponibles."),
                    _ => {}
                }
            }
            "3" => {
                match alquiler_activo.take() {
                    None => println!("No tenés un alquiler activo."),
                    Some((bici_id, token_preauth, inicio)) => {
                        let msg = MsgApp::DevolverBici { user_id, bici_id, inicio: inicio.clone(), token_preauth: token_preauth.clone() };
                        match enviar_con_retry(&mut client, &msg, &estaciones_ordenadas, &mut current_idx).await {
                            Some(RespEstacion::DevolucionOk { monto }) => {
                                println!("Devolución ok. Monto cobrado: ${:.2}", monto);
                            }
                            Some(RespEstacion::AlquilerError { motivo }) => {
                                println!("Error en devolución: {}", motivo);
                                alquiler_activo = Some((bici_id, token_preauth, inicio));
                            }
                            None => println!("No hay estaciones disponibles."),
                            _ => {}
                        }
                    }
                }
            }
            _ => println!("Opción inválida."),
        }
    }
}
