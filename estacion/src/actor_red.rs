use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::Sender;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use crate::actor_coordinador::{ActorCoordinador, PagosOk, PagosRechazado, PagosConectado, PagosDesconectado};
use serde::{Serialize, Deserialize};
use tipos::{BullyMsg, UserId};

#[derive(Serialize, Clone)]
#[serde(tag = "tipo")]
pub enum MsgPagos {
    PreAutorizar { alquiler_id: u32, user_id: u32, monto: f64 },
    Commit { alquiler_id: u32 },
    Cobrar { token: Option<String>, user_id: UserId, monto_real: f64 },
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

#[derive(Message)]
#[rtype(result = "()")]
struct PagosConectadoInterno { tx: Sender<MsgPagos> }

#[derive(Message)]
#[rtype(result = "()")]
struct PagosDesconectadoInterno;

pub struct ActorRed {
    pagos_addr: SocketAddr,
    puerto_bully: u16,
    coord_addr: Addr<ActorCoordinador>,
    pagos_tx: Option<Sender<MsgPagos>>,
    cola_pendiente: Vec<MsgPagos>,
}

impl ActorRed {
    pub fn new(pagos_addr: SocketAddr, puerto_bully: u16, coord_addr: Addr<ActorCoordinador>) -> Self {
        Self { pagos_addr, puerto_bully, coord_addr, pagos_tx: None, cola_pendiente: Vec::new() }
    }
}

impl Actor for ActorRed {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let pagos_addr = self.pagos_addr;
        let puerto_bully = self.puerto_bully;
        let red_self = ctx.address();

        let coord_bully = self.coord_addr.clone();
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

        let coord_pagos = self.coord_addr.clone();
        tokio::spawn(async move {
            loop {
                match TcpStream::connect(pagos_addr).await {
                    Ok(stream) => {
                        let (pagos_tx, mut pagos_rx) = tokio::sync::mpsc::channel::<MsgPagos>(64);
                        red_self.do_send(PagosConectadoInterno { tx: pagos_tx });

                        let (reader, mut writer) = stream.into_split();
                        let coord_read = coord_pagos.clone();

                        let mut read_handle = tokio::spawn(async move {
                            let mut lines = BufReader::new(reader).lines();
                            while let Ok(Some(line)) = lines.next_line().await {
                                match serde_json::from_str::<RespPagos>(&line) {
                                    Ok(RespPagos::Ok { token, alquiler_id }) => {
                                        coord_read.do_send(PagosOk { alquiler_id, token });
                                    }
                                    Ok(RespPagos::Rechazado { alquiler_id, .. }) => {
                                        coord_read.do_send(PagosRechazado { alquiler_id });
                                    }
                                    Err(e) => eprintln!("Error deserializando pagos: {e}"),
                                }
                            }
                        });

                        loop {
                            tokio::select! {
                                msg_opt = pagos_rx.recv() => {
                                    let Some(msg) = msg_opt else { break; };
                                    let json = serde_json::to_string(&msg).unwrap();
                                    if writer.write_all(format!("{}\n", json).as_bytes()).await.is_err() {
                                        eprintln!("Error escribiendo a pagos");
                                        break;
                                    }
                                }
                                _ = &mut read_handle => {
                                    // pagos cerró la conexión (detectado por el read task)
                                    break;
                                }
                            }
                        }
                        read_handle.abort();
                        red_self.do_send(PagosDesconectadoInterno);
                    }
                    Err(e) => eprintln!("No se pudo conectar a pagos: {e}"),
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
    }
}

impl Handler<PagosConectadoInterno> for ActorRed {
    type Result = ();
    fn handle(&mut self, msg: PagosConectadoInterno, _ctx: &mut Context<Self>) {
        self.pagos_tx = Some(msg.tx);
        let cola = std::mem::take(&mut self.cola_pendiente);
        let tx = self.pagos_tx.as_ref().unwrap();
        for queued in cola {
            let _ = tx.try_send(queued);
        }
        self.coord_addr.do_send(PagosConectado);
    }
}

impl Handler<PagosDesconectadoInterno> for ActorRed {
    type Result = ();
    fn handle(&mut self, _msg: PagosDesconectadoInterno, _ctx: &mut Context<Self>) {
        self.pagos_tx = None;
        self.coord_addr.do_send(PagosDesconectado);
    }
}

impl Handler<MsgRed> for ActorRed {
    type Result = ();

    fn handle(&mut self, msg: MsgRed, _ctx: &mut Context<Self>) {
        match msg {
            MsgRed::Pagos(msg_pagos) => {
                let sent = self.pagos_tx.as_ref()
                    .map(|tx| tx.try_send(msg_pagos.clone()).is_ok())
                    .unwrap_or(false);
                if !sent {
                    self.cola_pendiente.push(msg_pagos);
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
