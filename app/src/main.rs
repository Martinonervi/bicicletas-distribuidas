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

    let mut client = None;
    for estacion in estaciones_ordenadas {
        println!("Conectando a estación {}...", estacion.estacion_id);
        match Client::conectar(estacion.addr).await {
            Ok(c) => { println!("Conectado."); client = Some(c); break; }
            Err(_) => println!("Estación no disponible. Probando con otra..."),
        }
    }

    let mut client = client.expect("No hay estaciones disponibles.");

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
                let resp = client.enviar(&MsgApp::ConsultarDisponibilidad { ubicacion: (lat, lon) }).await;
                if let RespEstacion::DisponibilidadRes { estaciones } = resp {
                    for e in estaciones {
                        println!("  [{}] bicis: {:?} | slots libres: {}", e.station_id, e.bicis_disponibles, e.slots_libres);
                    }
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
                let resp = client.enviar(&MsgApp::SolicitarAlquiler { user_id, bici_id, slot_id }).await;
                match resp {
                    RespEstacion::AlquilerOk { bici_id, token_preauth, inicio } => {
                        println!("Alquiler confirmado. Bici: {} | Inicio: {}", bici_id, inicio);
                        alquiler_activo = Some((bici_id, Some(token_preauth), inicio));
                    }
                    RespEstacion::AlquilerError { motivo } => println!("Error: {}", motivo),
                    _ => {}
                }
            }
            "3" => {
                match alquiler_activo.take() {
                    None => println!("No tenés un alquiler activo."),
                    Some((bici_id, token_preauth, inicio)) => {
                        let resp = client.enviar(&MsgApp::DevolverBici {
                            user_id,
                            bici_id,
                            inicio,
                            token_preauth,
                        }).await;
                        if let RespEstacion::DevolucionOk { monto } = resp {
                            println!("Devolución ok. Monto cobrado: ${:.2}", monto);
                        }
                    }
                }
            }
            _ => println!("Opción inválida."),
        }
    }
}
