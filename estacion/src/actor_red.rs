use std::net::SocketAddr;
use tokio::net::TcpStream;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::Receiver;
use actix::Addr;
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

#[derive(Clone)]
pub enum MsgRed {
    Pagos(MsgPagos),
    EnviarBully { dest_addr: String, msg: BullyMsg },
}

pub struct ActorRed {
    pagos_addr: SocketAddr,
    rx: Receiver<MsgRed>,
    coord_addr: Addr<ActorCoordinador>,
}

impl ActorRed {
    pub fn new(pagos_addr: SocketAddr, rx: Receiver<MsgRed>, coord_addr: Addr<ActorCoordinador>) -> Self {
        Self { pagos_addr, rx, coord_addr }
    }

    pub async fn iniciar(mut self) {
        let stream = match TcpStream::connect(self.pagos_addr).await {
            Ok(s) => Some(s),
            Err(e) => { eprintln!("No se pudo conectar a pagos: {e}"); None }
        };

        let mut pagos_writer = None;
        if let Some(s) = stream {
            let (reader, writer) = s.into_split();
            pagos_writer = Some(writer);

            // lee resp de pagos
            let coord = self.coord_addr.clone();
            tokio::spawn(async move {
                let mut lineas = BufReader::new(reader).lines();
                while let Ok(Some(linea)) = lineas.next_line().await {
                    let resp: RespPagos = match serde_json::from_str(&linea) {
                        Ok(r) => r,
                        Err(e) => { eprintln!("Error deserializando respuesta pagos: {}", e); continue; }
                    };
                    match resp {
                        RespPagos::Ok { token, alquiler_id } => {
                            coord.do_send(PagosOk { alquiler_id, token });
                        }
                        RespPagos::Rechazado { alquiler_id, .. } => {
                            coord.do_send(PagosRechazado { alquiler_id });
                        }
                    }
                }
            });
        }

        //escribe lo que manda el coordinador
        tokio::spawn(async move {
            while let Some(msg_red) = self.rx.recv().await {
                match msg_red {
                    MsgRed::Pagos(msg) => {
                        if let Some(writer) = &mut pagos_writer {
                            let json = serde_json::to_string(&msg).unwrap();
                            let _ = writer.write_all(format!("{}\n", json).as_bytes()).await;
                        } else {
                            eprintln!("No hay conexion con pagos, ignorando mensaje");
                        }
                    }
                    MsgRed::EnviarBully { dest_addr, msg } => {
                        tokio::spawn(async move {
                            match TcpStream::connect(&dest_addr).await {
                                Ok(mut stream) => {
                                    let json = serde_json::to_string(&msg).unwrap();
                                    let _ = stream.write_all(format!("{}\n", json).as_bytes()).await;
                                }
                                Err(_) => {} // nodo caido, ignorar
                            }
                        });
                    }
                }
            }
        });
    }
}
