use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc::Sender;
use tipos::{MsgApp, RespEstacion};
use crate::actor_coordinador::*;


#[derive(Message)]
#[rtype(result = "()")]
pub struct EnviarRespuesta(pub RespEstacion);


pub struct ConexionActor {
    reader: Option<OwnedReadHalf>, //skt
    writer: Option<OwnedWriteHalf>, //skt
    coord_addr: Addr<ActorCoordinador>,
    writer_tx: Option<Sender<String>>, //canal interno para escribirle al cliente
}

impl ConexionActor {
    pub fn new(reader: OwnedReadHalf, writer: OwnedWriteHalf, coord_addr: Addr<ActorCoordinador>) -> Self {
        Self { reader: Some(reader), writer: Some(writer), coord_addr, writer_tx: None }
    }
}

impl Actor for ConexionActor {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<String>(32);
        self.writer_tx = Some(sender);
        let mut writer = self.writer.take().unwrap();

        //channel para escribirle al cliente, los handlers le mandan msjs
        tokio::spawn(async move {
            while let Some(msg) = receiver.recv().await {
                writer.write_all(format!("{}\n", msg).as_bytes()).await.unwrap();
            }
        });

        let reader = self.reader.take().unwrap();
        let coord = self.coord_addr.clone();
        let self_addr = ctx.address();

        //lee del cliente y le manda al coordinador
        tokio::spawn(async move {
            let mut lines = BufReader::new(reader).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: MsgApp = match serde_json::from_str(&line) {
                    Ok(m) => m,
                    Err(e) => { eprintln!("Error deserializando: {e}"); continue; }
                };
                match msg {
                    MsgApp::SolicitarAlquiler { user_id, bici_id, slot_id } => {
                        coord.do_send(SolicitarAlquiler {
                            user_id, bici_id, slot_id,
                            resp_addr: self_addr.clone(),
                        });
                    }
                    MsgApp::DevolverBici { bici_id, slot_id, .. } => {
                        coord.do_send(DevolverBici {
                            bici_id,
                            slot_id,
                            resp_addr: self_addr.clone(),
                        });
                    }
                    MsgApp::ConsultarDisponibilidad { ubicacion } => {
                        coord.do_send(ConsultarDisponibilidad {
                            resp_addr: self_addr.clone(),
                        });
                    }
                }
            }
        });
    }
}

//Nota: cada tipo de msj podria ser un handler, en este caso que solo reenvia no se cuanto sentido tiene

impl Handler<EnviarRespuesta> for ConexionActor {
    type Result = ();
    fn handle(&mut self, msg: EnviarRespuesta, _ctx: &mut Context<Self>) {
        if let Some(tx) = &self.writer_tx {
            let json = serde_json::to_string(&msg.0).unwrap();
            let _ = tx.try_send(json);
        }
    }
}
