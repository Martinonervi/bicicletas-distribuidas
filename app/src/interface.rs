use crate::AlquilerState;
use crate::client::MsgApp;
use crate::constants::INTERFACE_WAIT_DURATION;
use logger::Logger;
use std::io::Write;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// Lee una línea de stdin y la devuelve sin espacios en los extremos.
///
/// # Retorna
/// - [`String`]: la línea leída, o una cadena vacía si falla la lectura.
fn leer_linea() -> String {
    let mut input = String::new();
    match std::io::stdin().read_line(&mut input) {
        Ok(_) => input.trim().to_string(),
        Err(_) => String::new(),
    }
}

/// Bucle de la interfaz de consola: muestra el menú y envía los comandos del usuario.
///
/// # Argumentos
/// - `user_id`: identificador del usuario de esta sesión.
/// - `alquiler_activo`: estado compartido del alquiler en curso.
/// - `ubicacion_actual`: ubicación compartida del usuario.
/// - `tx_cmd`: canal por el que se envían los comandos a la tarea de red.
/// - 'log_global': logger global en app.
pub fn run_interface_loop(
    user_id: u32,
    alquiler_activo: Arc<Mutex<AlquilerState>>,
    ubicacion_actual: Arc<Mutex<(f64, f64)>>,
    tx_cmd: mpsc::Sender<MsgApp>,
    log_global: Arc<Logger>,
) {
    loop {
        println!("\nMenú Principal:");
        println!("1. Consultar disponibilidad por zona");
        println!("2. Solicitar alquiler de bicicleta");
        println!("3. Devolver bicicleta activa");
        print!("> Elija una opción: ");
        let _ = std::io::stdout().flush();

        match leer_linea().as_str() {
            "1" => {
                print!("Ingrese latitud de consulta: ");
                let _ = std::io::stdout().flush();
                let lat_str = leer_linea();
                let Ok(lat_c) = lat_str.parse::<f64>() else {
                    log_global.error_ln("Error: Latitud inválida.");
                    continue;
                };

                print!("Ingrese longitud de consulta: ");
                let _ = std::io::stdout().flush();
                let lon_str = leer_linea();
                let Ok(lon_c) = lon_str.parse::<f64>() else {
                    log_global.error_ln("Error: Longitud inválida.");
                    continue;
                };

                match ubicacion_actual.lock() {
                    Ok(mut g) => *g = (lat_c, lon_c),
                    Err(_) => continue,
                }
                let msg = MsgApp::ConsultarDisponibilidad {
                    ubicacion: (lat_c, lon_c),
                };
                if tx_cmd.blocking_send(msg).is_err() {
                    break;
                }

                std::thread::sleep(INTERFACE_WAIT_DURATION);
            }
            "2" => {
                let tiene_alquiler = match alquiler_activo.lock() {
                    Ok(g) => g.is_some(),
                    Err(_) => continue,
                };
                if tiene_alquiler {
                    println!("Ya tenés un alquiler en curso.");
                    continue;
                }
                print!("> Ingrese slot_id deseado de la estación actual: ");
                let _ = std::io::stdout().flush();
                let slot_str = leer_linea();
                let Ok(slot_id) = slot_str.parse::<u32>() else {
                    log_global.error_ln("Error: ID de slot inválido.");
                    continue;
                };

                let msg = MsgApp::SolicitarAlquiler { user_id, slot_id };
                if tx_cmd.blocking_send(msg).is_err() {
                    break;
                }
                std::thread::sleep(INTERFACE_WAIT_DURATION);
            }
            "3" => {
                let locked = match alquiler_activo.lock() {
                    Ok(g) => g,
                    Err(_) => continue,
                };
                if locked.is_some() {
                    print!("> Ingrese slot_id de la estación donde dejarás la bici: ");
                    let _ = std::io::stdout().flush();
                    drop(locked);

                    let slot_str = leer_linea();
                    let Ok(slot_id) = slot_str.parse::<u32>() else {
                        log_global.error_ln("Error: ID de slot inválido.");
                        continue;
                    };

                    let locked = match alquiler_activo.lock() {
                        Ok(g) => g,
                        Err(_) => continue,
                    };
                    if let Some(bici_id) = *locked {
                        drop(locked);
                        let msg = MsgApp::DevolverBici {
                            user_id,
                            bici_id,
                            slot_id,
                        };
                        if tx_cmd.blocking_send(msg).is_err() {
                            break;
                        }
                    }
                } else {
                    println!("No registrás ningún alquiler activo en la app.");
                }
                std::thread::sleep(INTERFACE_WAIT_DURATION);
            }
            _ => log_global.error_ln("Selección inválida, intente de nuevo."),
        }
    }
}
