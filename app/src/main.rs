mod client;
mod config;
mod constants;
mod interface;
mod network;

use client::MsgApp;
use config::{cargar_estaciones, cargar_n_mas_cercanas};
use constants::CMD_CHANNEL_CAPACITY;
use logger::Logger;

use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Estado del alquiler activo del usuario: `Some(bici_id)` si hay uno en curso.
pub type AlquilerState = Option<u32>;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let quiet = args.contains(&"-q".to_string());

    Logger::clear_session_logs(&["app.log"]);
    let log_global = Arc::new(Logger::new("app.log", quiet));

    log_global.info("Iniciando aplicación de alquiler de bicicletas...");

    if args.len() < 4 {
        log_global.error(
            "Uso incorrecto. Formato requerido: cargo run -- <user_id> <latitud> <longitud>",
        );
        std::process::exit(1);
    }

    let Ok(user_id) = args[1].parse::<u32>() else {
        log_global.error("Error: <user_id> debe ser un número entero positivo.");
        std::process::exit(1);
    };

    let Ok(lat) = args[2].parse::<f64>() else {
        log_global.error("Error: <latitud> debe ser un número decimal válido.");
        std::process::exit(1);
    };

    let Ok(lon) = args[3].parse::<f64>() else {
        log_global.error("Error: <longitud> debe ser un número decimal válido.");
        std::process::exit(1);
    };

    let estaciones = match cargar_estaciones() {
        Ok(e) => e,
        Err(e) => {
            log_global.error(&e.to_string());
            std::process::exit(1);
        }
    };
    let n = estaciones.len();
    let estaciones_ordenadas = cargar_n_mas_cercanas(estaciones, (lat, lon), n);

    let mut current_idx = 0;
    let Some(client) =
        network::reconectar(&estaciones_ordenadas, &mut current_idx, log_global.clone()).await
    else {
        log_global.error("Error crítico: No hay estaciones disponibles en la red. Saliendo...");
        std::process::exit(1);
    };

    let alquiler_activo: Arc<Mutex<AlquilerState>> = Arc::new(Mutex::new(None));
    let ubicacion_actual: Arc<Mutex<(f64, f64)>> = Arc::new(Mutex::new((lat, lon)));

    let (tx_cmd, rx_cmd) = mpsc::channel::<MsgApp>(CMD_CHANNEL_CAPACITY);

    let alquiler_clone = alquiler_activo.clone();
    let ubicacion_clone = ubicacion_actual.clone();
    let log_global_nw = log_global.clone();

    tokio::spawn(async move {
        network::run_network_loop(
            estaciones_ordenadas,
            current_idx,
            client,
            alquiler_clone,
            ubicacion_clone,
            rx_cmd,
            log_global_nw,
        )
        .await;
    });

    let log_global_in = log_global.clone();

    let stdin_task = tokio::task::spawn_blocking(move || {
        interface::run_interface_loop(
            user_id,
            alquiler_activo,
            ubicacion_actual,
            tx_cmd,
            log_global_in,
        );
    });

    let _ = stdin_task.await;
}
