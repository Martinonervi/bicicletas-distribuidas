use crate::actor_coordinador::*;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use tipos::{MsgApp, RespEstacion};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc::{Receiver, Sender};

#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarRespuesta(pub RespEstacion);

pub struct ConexionActor {
    reader: Option<OwnedReadHalf>,
    writer: Option<OwnedWriteHalf>,
    coord_addr: Addr<ActorCoordinador>,
    writer_tx: Option<Sender<String>>,
}

impl ConexionActor {
    pub fn new(
        reader: OwnedReadHalf,
        writer: OwnedWriteHalf,
        coord_addr: Addr<ActorCoordinador>,
    ) -> Self {
        Self {
            reader: Some(reader),
            writer: Some(writer),
            coord_addr,
            writer_tx: None,
        }
    }
}

async fn tarea_escritura(mut writer: OwnedWriteHalf, mut receiver: Receiver<String>) {
    while let Some(msg) = receiver.recv().await {
        if writer
            .write_all(format!("{}\n", msg).as_bytes())
            .await
            .is_err()
        {
            break;
        }
    }
}

async fn tarea_lectura(
    reader: OwnedReadHalf,
    coord: Addr<ActorCoordinador>,
    self_addr: Addr<ConexionActor>,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let msg: MsgApp = match serde_json::from_str(&line) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("Error deserializando: {e}");
                continue;
            }
        };
        match msg {
            MsgApp::SolicitarAlquiler { user_id, slot_id } => {
                coord.do_send(SolicitarAlquiler {
                    user_id,
                    slot_id,
                    resp_addr: self_addr.clone(),
                });
            }
            MsgApp::DevolverBici {
                bici_id, slot_id, ..
            } => {
                coord.do_send(DevolverBici {
                    bici_id,
                    slot_id,
                    resp_addr: self_addr.clone(),
                });
            }
            MsgApp::ConsultarDisponibilidad { .. } => {
                coord.do_send(ConsultarDisponibilidad {
                    resp_addr: self_addr.clone(),
                });
            }
            MsgApp::ConsultarRol => {
                coord.do_send(ConsultarRol {
                    resp_addr: self_addr.clone(),
                });
            }
        }
    }
}

impl Actor for ConexionActor {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let (sender, receiver) = tokio::sync::mpsc::channel::<String>(32);
        self.writer_tx = Some(sender);

        let (Some(writer), Some(reader)) = (self.writer.take(), self.reader.take()) else {
            //eprintln!("ESTACION {}: error al iniciar conexión: writer/reader no disponibles", self.estacion_id);
            return;
        };
        tokio::spawn(tarea_escritura(writer, receiver));
        tokio::spawn(tarea_lectura(
            reader,
            self.coord_addr.clone(),
            ctx.address(),
        ));
    }
}

impl Handler<EnviarRespuesta> for ConexionActor {
    type Result = ();
    fn handle(&mut self, msg: EnviarRespuesta, _ctx: &mut Context<Self>) {
        if let Some(tx) = &self.writer_tx {
            match serde_json::to_string(&msg.0) {
                Ok(json) => {
                    let _ = tx.try_send(json);
                }
                Err(e) => eprintln!("Error serializando respuesta: {}", e),
            }
        }
    }
}
