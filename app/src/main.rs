mod client;
use client::{Client, MensajeEstacion, RespuestaEstacion};
use serde::Deserialize;
use std::net::SocketAddr;

#[derive(Deserialize)]
struct InfoEstacion {
    estacion_id: String,
    addr: SocketAddr,
    ubicacion: (f64, f64),
}

fn cargar_estaciones() -> Vec<InfoEstacion> {
    let json = std::fs::read_to_string("estaciones.json").unwrap();
    serde_json::from_str(&json).unwrap()
}

fn cargar_n_mas_cercanas(estaciones: Vec<InfoEstacion>, ubicacion: (f64, f64), n: usize) -> Vec<InfoEstacion> {
    let mut con_dist: Vec<(f64, InfoEstacion)> = estaciones
        .into_iter()
        .map(|e| (distancia(e.ubicacion, ubicacion), e))
        .collect();

    con_dist.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    con_dist.into_iter().take(n).map(|(_, e)| e).collect()
}

fn distancia(dist_1: (f64, f64), dist_2: (f64, f64)) -> f64 {
    let dx = dist_1.0 - dist_2.0;
    let dy = dist_1.1 - dist_2.1;
    (dx * dx + dy * dy).sqrt()
}

fn leer_linea() -> String {
    let mut input = String::new();
    std::io::stdin().read_line(&mut input).unwrap();
    input.trim().to_string()
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let user_id = args[1].clone();
    let lat: f64 = args[2].parse().unwrap();
    let lon: f64 = args[3].parse().unwrap();

    let estaciones = cargar_estaciones();
    let n = estaciones.len();
    let estaciones_ordenadas = cargar_n_mas_cercanas(estaciones, (lat, lon), n);

    let mut client = None;
    for estacion in estaciones_ordenadas {
        println!("Conectando a estación {}...", estacion.estacion_id);
        match Client::conectar(estacion.addr).await {
            Ok(c) => {
                println!("Conectado.");
                client = Some(c);
                break;
            }
            Err(e) => println!("Estacion no dispobile. Probando con otra"),
        }
    }

    let mut client = client.expect("No hay estaciones disponibles.");

    // (bici_id, token_preauth, inicio)
    let mut alquiler_activo: Option<(String, Option<String>, String)> = None;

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
                let resp = client.enviar(&MensajeEstacion::ConsultarDisponibilidad { ubicacion: (lat, lon) }).await;
                if let RespuestaEstacion::DisponibilidadRes { estaciones } = resp {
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
                let bici_id = leer_linea();
                let resp = client.enviar(&MensajeEstacion::SolicitarAlquiler {
                    user_id: user_id.clone(),
                    bici_id,
                }).await;
                match resp {
                    RespuestaEstacion::AlquilerOk { bici_id, token_preauth, inicio } => {
                        println!("Alquiler confirmado. Bici: {} | Inicio: {}", bici_id, inicio);
                        alquiler_activo = Some((bici_id, token_preauth, inicio));
                    }
                    RespuestaEstacion::AlquilerError { motivo } => println!("Error: {}", motivo),
                    _ => {}
                }
            }
            "3" => {
                match alquiler_activo.take() {
                    None => println!("No tenés un alquiler activo."),
                    Some((bici_id, token_preauth, inicio)) => {
                        let resp = client.enviar(&MensajeEstacion::DevolverBici {
                            user_id: user_id.clone(),
                            bici_id,
                            inicio,
                            token_preauth,
                        }).await;
                        if let RespuestaEstacion::DevolucionOk { monto } = resp {
                            println!("Devolución ok. Monto cobrado: ${:.2}", monto);
                        }
                    }
                }
            }
            _ => println!("Opción inválida."),
        }
    }
}
