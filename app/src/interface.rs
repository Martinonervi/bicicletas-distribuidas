use crate::client::MsgApp;
use crate::AlquilerState;
use crate::constants::INTERFACE_WAIT_DURATION;
use std::sync::{Arc, Mutex};
use std::io::Write;
use tokio::sync::mpsc;

fn leer_linea() -> String {
    let mut input = String::new();
    std::io::stdin().read_line(&mut input).unwrap();
    input.trim().to_string()
}

pub fn run_interface_loop(
    user_id: u32,
    alquiler_activo: Arc<Mutex<AlquilerState>>,
    ubicacion_actual: Arc<Mutex<(f64, f64)>>,
    tx_cmd: mpsc::Sender<MsgApp>,
) {
    loop {
        println!("\nMenú Principal:");
        println!("1. Consultar disponibilidad por zona");
        println!("2. Solicitar alquiler de bicicleta");
        println!("3. Devolver bicicleta activa");
        print!("> Elija una opción: ");
        std::io::stdout().flush().unwrap();

        match leer_linea().as_str() {
            "1" => {
                print!("Ingrese latitud de consulta: ");
                std::io::stdout().flush().unwrap();
                let lat_str = leer_linea();
                let Ok(lat_c) = lat_str.parse::<f64>() else {
                    println!("Error: Latitud inválida.");
                    continue;
                };

                print!("Ingrese longitud de consulta: ");
                std::io::stdout().flush().unwrap();
                let lon_str = leer_linea();
                let Ok(lon_c) = lon_str.parse::<f64>() else {
                    println!("Error: Longitud inválida.");
                    continue;
                };

                *ubicacion_actual.lock().unwrap() = (lat_c, lon_c);
                let msg = MsgApp::ConsultarDisponibilidad { ubicacion: (lat_c, lon_c) };
                if tx_cmd.blocking_send(msg).is_err() { break; }

                std::thread::sleep(INTERFACE_WAIT_DURATION);
            }
            "2" => {
                if alquiler_activo.lock().unwrap().is_some() {
                    println!("Ya tenés un alquiler en curso.");
                    continue;
                }
                print!("> Ingrese slot_id deseado de la estación actual: ");
                std::io::stdout().flush().unwrap();
                let slot_str = leer_linea();
                let Ok(slot_id) = slot_str.parse::<u32>() else {
                    println!("Error: ID de slot inválido.");
                    continue;
                };

                let msg = MsgApp::SolicitarAlquiler { user_id, slot_id };
                if tx_cmd.blocking_send(msg).is_err() { break; }
                std::thread::sleep(INTERFACE_WAIT_DURATION);
            }
            "3" => {
                let locked = alquiler_activo.lock().unwrap();
                if let Some((bici_id, token_preauth, inicio)) = locked.as_ref() {
                    print!("> Ingrese slot_id de la estación donde dejarás la bici: ");
                    std::io::stdout().flush().unwrap();
                    drop(locked);

                    let slot_str = leer_linea();
                    let Ok(slot_id) = slot_str.parse::<u32>() else {
                        println!("Error: ID de slot inválido.");
                        continue;
                    };

                    let locked = alquiler_activo.lock().unwrap();
                    if let Some((bici_id, token_preauth, inicio)) = locked.as_ref() {
                        let msg = MsgApp::DevolverBici {
                            user_id,
                            bici_id: *bici_id,
                            slot_id,
                            inicio: inicio.clone(),
                            token_preauth: token_preauth.clone()
                        };
                        drop(locked);
                        if tx_cmd.blocking_send(msg).is_err() { break; }
                    }
                } else {
                    println!("No registrás ningún alquiler activo en la app.");
                }
                std::thread::sleep(INTERFACE_WAIT_DURATION);
            }
            _ => println!("Selección inválida, intente de nuevo."),
        }
    }
}