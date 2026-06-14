mod actor_slot;
mod actor_coordinador;
mod config;
mod actor_red;
mod actor_conexion;
mod mensajes;
mod estado_local;

use actix::{Actor, AsyncContext};
use actor_coordinador::*;
use actor_red::ActorRed;
use actor_conexion::ConexionActor;
use config::EstacionConfig;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tipos::BullyMsg;

fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let path = &args[1];
    let contenido = std::fs::read_to_string(path).unwrap();
    let cfg: EstacionConfig = serde_json::from_str(&contenido).unwrap();

    let system = actix::System::new();
    system.block_on(async move {
        let pagos_addr = "127.0.0.1:8081".parse().unwrap();
        let puerto_app = cfg.puerto_app;
        let puerto_estaciones = cfg.puerto_estaciones;

    let coord_addr = ActorCoordinador::create(|ctx| {
        let red_addr = ActorRed::new(pagos_addr, puerto_estaciones, ctx.address()).start();
        ActorCoordinador::new(cfg, red_addr)
    });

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


    });

    system.run()
}
