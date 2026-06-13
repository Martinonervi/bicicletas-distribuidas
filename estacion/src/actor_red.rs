use std::net::SocketAddr;
use tokio::net::TcpStream;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::Sender;
use actix::{Actor, Addr, Context, Handler, Message};
use crate::actor_coordinador::{ActorCoordinador, PagosOk, PagosRechazado};
use serde::{Serialize, Deserialize};
use tipos::BullyMsg;

#[derive(Serialize, Clone)]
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
    Rechazado { alquiler_id: u32, motivo: String },
}

#[derive(Clone, Message)]
#[rtype(result = "()")]
pub enum MsgRed {
    Pagos(MsgPagos),
    EnviarBully { dest_addr: String, msg: BullyMsg },
}

pub struct ActorRed {
    pagos_addr: SocketAddr,
    puerto_bully: u16, //puerto donde la estacion escucha msjs Bully
    coord_addr: Addr<ActorCoordinador>,
    pagos_tx: Option<Sender<MsgPagos>>,
}

impl ActorRed {
    pub fn new(pagos_addr: SocketAddr, puerto_bully: u16, coord_addr: Addr<ActorCoordinador>) -> Self {
        Self { pagos_addr, puerto_bully, coord_addr, pagos_tx: None }
    }
}

impl Actor for ActorRed {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Context<Self>) {
        let pagos_addr = self.pagos_addr;
        let puerto_bully = self.puerto_bully;
        let coord = self.coord_addr.clone();

        // listener bully, se los pasa al coordinador
        let coord_bully = coord.clone();
        tokio::spawn(async move {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", puerto_bully)).await.unwrap();
            println!("Escuchando bully en puerto {}", puerto_bully);
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let coord = coord_bully.clone();
                tokio::spawn(async move {
                    use crate::actor_coordinador::IncomingBully;
                    let mut lines = tokio::io::BufReader::new(socket).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        match serde_json::from_str::<tipos::BullyMsg>(&line) {
                            Ok(msg) => coord.do_send(IncomingBully(msg)),
                            Err(e) => eprintln!("Error deserializando bully: {e}"),
                        }
                    }
                });
            }
        });
        let (pagos_tx, mut pagos_rx) = tokio::sync::mpsc::channel::<MsgPagos>(32);
        self.pagos_tx = Some(pagos_tx);

        tokio::spawn(async move {
            let stream = match TcpStream::connect(pagos_addr).await {
                Ok(s) => s,
                Err(e) => { eprintln!("No se pudo conectar a pagos: {e}"); return; }
            };
            let (reader, mut writer) = stream.into_split();

            // lee respuestas de pagos y se las pasa al coordinador
            tokio::spawn(async move {
                let mut lines = BufReader::new(reader).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let resp: RespPagos = match serde_json::from_str(&line) {
                        Ok(r) => r,
                        Err(e) => { eprintln!("Error deserializando pagos: {e}"); continue; }
                    };
                    match resp {
                        RespPagos::Ok { token, alquiler_id } => coord.do_send(PagosOk { alquiler_id, token }),
                        RespPagos::Rechazado { alquiler_id, .. } => coord.do_send(PagosRechazado { alquiler_id }),
                    }
                }
            });

            // escribe mensajes a pagos, los handlers le hablan por un channel
            while let Some(msg) = pagos_rx.recv().await {
                let json = serde_json::to_string(&msg).unwrap();
                if writer.write_all(format!("{}\n", json).as_bytes()).await.is_err() {
                    eprintln!("Error escribiendo a pagos");
                    break;
                }
            }
        });
    }
}

impl Handler<MsgRed> for ActorRed {
    type Result = ();

    fn handle(&mut self, msg: MsgRed, _ctx: &mut Context<Self>) {
        match msg {
            MsgRed::Pagos(msg_pagos) => {
                if let Some(tx) = &self.pagos_tx {
                    let _ = tx.try_send(msg_pagos);
                } else {
                    eprintln!("No hay conexión con pagos, ignorando mensaje");
                }
            }
            MsgRed::EnviarBully { dest_addr, msg } => {
                tokio::spawn(async move {
                    match TcpStream::connect(&dest_addr).await {
                        Ok(mut stream) => {
                            let json = serde_json::to_string(&msg).unwrap();
                            let _ = stream.write_all(format!("{}\n", json).as_bytes()).await;
                        }
                        Err(_) => {}
                    }
                });
            }
        }
    }
}
