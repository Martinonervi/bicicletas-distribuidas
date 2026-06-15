mod client;
mod config;
mod network;
mod interface;
mod constants;

use client::MsgApp;
use config::{cargar_estaciones, cargar_n_mas_cercanas};
use constants::CMD_CHANNEL_CAPACITY;

use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

pub type AlquilerState = Option<(u32, Option<String>, String)>;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!("Uso incorrecto. Formato requerido: cargo run -- <user_id> <latitud> <longitud>");
        std::process::exit(1);
    }

    let Ok(user_id) = args[1].parse::<u32>() else {
        eprintln!("Error: <user_id> debe ser un número entero positivo.");
        std::process::exit(1);
    };

    let Ok(lat) = args[2].parse::<f64>() else {
        eprintln!("Error: <latitud> debe ser un número decimal válido.");
        std::process::exit(1);
    };

    let Ok(lon) = args[3].parse::<f64>() else {
        eprintln!("Error: <longitud> debe ser un número decimal válido.");
        std::process::exit(1);
    };

    let estaciones = cargar_estaciones();
    let n = estaciones.len();
    let estaciones_ordenadas = cargar_n_mas_cercanas(estaciones, (lat, lon), n);

    // Intentamos la primera conexión antes de pintar menú o lanzar hilos
    let mut current_idx = 0;
    let Some(client) = network::reconectar(&estaciones_ordenadas, &mut current_idx).await else {
        println!("\nError crítico: No hay estaciones disponibles en la red. Saliendo...");
        std::process::exit(1);
    };

    let alquiler_activo: Arc<Mutex<AlquilerState>> = Arc::new(Mutex::new(None));
    let ubicacion_actual: Arc<Mutex<(f64, f64)>> = Arc::new(Mutex::new((lat, lon)));

    let (tx_cmd, rx_cmd) = mpsc::channel::<MsgApp>(CMD_CHANNEL_CAPACITY);

    let alquiler_clone = alquiler_activo.clone();
    let ubicacion_clone = ubicacion_actual.clone();

    // Pasamos el cliente ya conectado al loop de red background
    tokio::spawn(async move {
        network::run_network_loop(
            estaciones_ordenadas,
            current_idx,
            client,
            alquiler_clone,
            ubicacion_clone,
            rx_cmd,
        ).await;
    });

    // Ahora la interfaz inicia sabiendo que la red está lista
    let stdin_task = tokio::task::spawn_blocking(move || {
        interface::run_interface_loop(user_id, alquiler_activo, ubicacion_actual, tx_cmd);
    });

    let _ = stdin_task.await;
}