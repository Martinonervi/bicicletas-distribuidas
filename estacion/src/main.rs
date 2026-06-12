mod actor_slot;
mod actor_coordinador;
mod config;
mod actor_red;
mod actor_conexion;
mod mensajes;

use actix::Actor;
use actor_coordinador::*;
use actor_red::ActorRed;
use config::EstacionConfig;
use tokio::io::{AsyncBufReadExt, BufReader};
use actor_conexion::*;
use mensajes::*;

#[actix::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = &args[1];
    let contenido = std::fs::read_to_string(path).unwrap();
    let cfg: EstacionConfig = serde_json::from_str(&contenido).unwrap();

    let pagos_addr = "127.0.0.1:8081".parse().unwrap();
    let (red_tx, red_rx) = tokio::sync::mpsc::channel(32);

    let coord_addr = ActorCoordinador::new(cfg, red_tx).start();

    let actor_red = ActorRed::new(pagos_addr, red_rx, coord_addr.clone());
    actor_red.conectar_pagos().await;

    // lector de stdin
    let coord_addr_clone = coord_addr.clone();
    tokio::spawn(async move {
        let stdin = tokio::io::stdin();
        let mut lines = BufReader::new(stdin).lines();
        while let Some(line) = lines.next_line().await.unwrap() {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() == 2 {
                if let (Ok(slot_id), Ok(bici_id)) = (parts[0].parse(), parts[1].parse()) {
                    coord_addr_clone.do_send(BiciDetectada { slot_id, bici_id });
                }
            }
        }
    });

    // listener TCP para conexiones de apps
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await.unwrap();
    let coord_addr_listener = coord_addr.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let (reader, writer) = socket.into_split();
            let conexion_addr = ConexionActor::new(writer).start();
            let coord = coord_addr_listener.clone();
            tokio::spawn(async move {
                let mut lineas = BufReader::new(reader).lines();
                while let Some(linea) = lineas.next_line().await.unwrap() {
                    let msg: MsgApp = match serde_json::from_str(&linea) {
                        Ok(m) => m,
                        Err(e) => { eprintln!("Error deserializando: {}", e); continue; }
                    };
                    match msg {
                        MsgApp::SolicitarAlquiler { user_id, slot_id, bici_id } => {
                            coord.do_send(SolicitarAlquiler {
                                user_id, slot_id, bici_id,
                                resp_addr: conexion_addr.clone(),
                            });
                        }
                        MsgApp::ConsultarDisponibilidad { ubicacion } => {
                            // depende del lider esto
                        }
                    }
                }
            });
        }
    });

    // mantener el proceso vivo
    tokio::signal::ctrl_c().await.unwrap();
}