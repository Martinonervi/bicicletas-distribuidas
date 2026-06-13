use std::net::SocketAddr;
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::Receiver;
use actix::Addr;
use crate::actor_coordinador::{ActorCoordinador, PagosOk, PagosRechazado};
use serde::{Serialize, Deserialize};

#[derive(Serialize)]
#[serde(tag = "tipo")]
pub enum MsgPagos {
    PreAutorizar { alquiler_id: u32, user_id: u32, monto: f64 },
    Commit { alquiler_id: u32 },
    Cobrar { token: String, monto_real: f64 },
    Revertir { token: String },
}

#[derive(Deserialize)]
#[serde(tag = "tipo")]
enum RespPagos {
    Ok { token: String, alquiler_id: u32 },
    Rechazado { alquiler_id: u32 },
}

pub struct ActorRed {
    pagos_addr: SocketAddr,
    rx: Receiver<MsgPagos>,
    coord_addr: Addr<ActorCoordinador>,
}

impl ActorRed {
    pub fn new(pagos_addr: SocketAddr, rx: Receiver<MsgPagos>, coord_addr: Addr<ActorCoordinador>) -> Self {
        Self { pagos_addr, rx, coord_addr }
    }

    pub async fn conectar_pagos(mut self) {
        let stream = match TcpStream::connect(self.pagos_addr).await {
            Ok(s) => s,
            Err(e) => { eprintln!("No se pudo conectar a pagos: {e}"); return; }
        };
        let (reader, mut writer) = stream.into_split();

        // task que lee respuestas de pagos y las manda al coordinador
        let coord = self.coord_addr.clone();
        tokio::spawn(async move {
            let mut lineas = BufReader::new(reader).lines();
            while let Some(linea) = lineas.next_line().await.unwrap() {
                let resp: RespPagos = match serde_json::from_str(&linea) {
                    Ok(r) => r,
                    Err(e) => { eprintln!("Error deserializando respuesta pagos: {}", e); continue; }
                };
                match resp {
                    RespPagos::Ok { token, alquiler_id } => {
                        coord.do_send(PagosOk { alquiler_id, token });
                    }
                    RespPagos::Rechazado { alquiler_id } => {
                        coord.do_send(PagosRechazado { alquiler_id });
                    }
                }
            }
        });

        // task que lee del canal y escribe al socket
        tokio::spawn(async move {
            while let Some(msg) = self.rx.recv().await {
                let json = serde_json::to_string(&msg).unwrap();
                writer.write_all(format!("{}\n", json).as_bytes()).await.unwrap();
            }
        });
    }
}
