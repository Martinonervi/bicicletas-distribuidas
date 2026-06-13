mod actor_slot;
mod actor_coordinador;
mod config;
mod actor_red;
mod actor_conexion;
mod mensajes;

use actix::Actor;
use actor_coordinador::*;
use actor_red::{ActorRed, MsgRed};
use actor_conexion::ConexionActor;
use config::EstacionConfig;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tipos::BullyMsg;

#[actix::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = &args[1];
    let contenido = std::fs::read_to_string(path).unwrap();
    let cfg: EstacionConfig = serde_json::from_str(&contenido).unwrap();

    let pagos_addr = "127.0.0.1:8081".parse().unwrap();
    let puerto_app = cfg.puerto_app;
    let puerto_estaciones = cfg.puerto_estaciones;
    let (red_tx, red_rx) = tokio::sync::mpsc::channel::<MsgRed>(32);

    let coord_addr = ActorCoordinador::new(cfg, red_tx).start();

    let actor_red = ActorRed::new(pagos_addr, red_rx, coord_addr.clone());
    actor_red.iniciar().await;

    // lector de stdin (sensor físico de bici)
    let coord_stdin = coord_addr.clone();
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() == 2 {
                if let (Ok(slot_id), Ok(bici_id)) = (parts[0].parse(), parts[1].parse()) {
                    coord_stdin.do_send(BiciDetectada { slot_id, bici_id });
                }
            }
        }
    });

    // listener TCP — el ConexionActor se inicia en el arbiter de actix
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", puerto_app)).await.unwrap();
    let arbiter = actix::Arbiter::current();
    let coord_bully = coord_addr.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let (reader, writer) = socket.into_split();
            let coord = coord_addr.clone();
            //necesito qu eel arbiter registre el actor (como estoy dentro de una tarea no lo registra automaticamete me parece)
            arbiter.spawn(async move {
                ConexionActor::new(reader, writer, coord).start();
            });
        }
    });

    // listener TCP para mensajes bully de otras estaciones
    let listener_bully = tokio::net::TcpListener::bind(("127.0.0.1", puerto_estaciones)).await.unwrap();
    println!("Escuchando bully en puerto {}", puerto_estaciones);
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener_bully.accept().await.unwrap();
            let coord = coord_bully.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(socket).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    match serde_json::from_str::<BullyMsg>(&line) {
                        Ok(msg) => coord.do_send(IncomingBully(msg)),
                        Err(e) => eprintln!("Error deserializando bully: {e}"),
                    }
                }
            });
        }
    });

    tokio::signal::ctrl_c().await.unwrap();
}
