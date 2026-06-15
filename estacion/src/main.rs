mod actor_slot;
mod actor_coordinador;
mod config;
mod actor_red;
mod actor_conexion;
mod estado_local;

use actix::{Actor, Addr, AsyncContext};
use actor_coordinador::*;
use actor_red::{ActorRed, SetOffline};
use actor_conexion::ConexionActor;
use config::EstacionConfig;
use tokio::io::{AsyncBufReadExt, BufReader};

const CMD_OFFLINE: &str = "offline";
const CMD_ONLINE: &str = "online";
const CMD_BICI_DETECTADA: &str = "bici_detectada";

async fn escuchar_stdin(coord: Addr<ActorCoordinador>, red: Addr<ActorRed>) {
    println!("Comandos disponibles:");
    println!("  {}", CMD_OFFLINE);
    println!("  {}", CMD_ONLINE);
    println!("  {} <slot_id> <bici_id>", CMD_BICI_DETECTADA);

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let parts: Vec<&str> = line.split_whitespace().collect();
        match parts.as_slice() {
            [CMD_OFFLINE] => red.do_send(SetOffline(true)),
            [CMD_ONLINE]  => red.do_send(SetOffline(false)),
            [_, slot, bici] => {
                if let (Ok(slot_id), Ok(bici_id)) = (slot.parse(), bici.parse()) {
                    coord.do_send(BiciDetectada { slot_id, bici_id });
                } else {
                    println!("Error: <slot_id> y <bici_id> deben ser números enteros.");
                }
            }
            _ => println!("Comando no reconocido: '{}'", line),
        }
    }
}

async fn escuchar_app(coord: Addr<ActorCoordinador>, puerto_app: u16) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", puerto_app)).await.unwrap();
    let arbiter = actix::Arbiter::current();
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let (reader, writer) = socket.into_split();
        let coord = coord.clone();
        arbiter.spawn(async move {
            ConexionActor::new(reader, writer, coord).start();
        });
    }
}

#[actix::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = &args[1];
    let contenido = std::fs::read_to_string(path).unwrap();
    let cfg: EstacionConfig = serde_json::from_str(&contenido).unwrap();

    let pagos_addr = cfg.pagos_addr.parse().unwrap();
    let puerto_app = cfg.puerto_app;
    let puerto_estaciones = cfg.puerto_estaciones;

    let mut red_slot: Option<Addr<ActorRed>> = None;
    let coord_addr = ActorCoordinador::create(|ctx| {
        let red = ActorRed::new(pagos_addr, puerto_estaciones, ctx.address()).start();
        red_slot = Some(red.clone());
        ActorCoordinador::new(cfg, red)
    });
    let red_addr = red_slot.unwrap();

    tokio::spawn(escuchar_app(coord_addr.clone(), puerto_app));
    escuchar_stdin(coord_addr, red_addr).await;
}
