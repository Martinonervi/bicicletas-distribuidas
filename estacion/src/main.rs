mod actor_slot;
mod actor_coordinador;
mod config;

use actix::Actor;
use actor_coordinador::*;
use config::EstacionConfig;
use tokio::io::{AsyncBufReadExt, BufReader};

#[actix::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = &args[1];
    let contenido = std::fs::read_to_string(path).unwrap();
    let cfg: EstacionConfig = serde_json::from_str(&contenido).unwrap();

    let coord_addr = ActorCoordinador::new(cfg).start();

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

    // mantener el proceso vivo
    tokio::signal::ctrl_c().await.unwrap();
}