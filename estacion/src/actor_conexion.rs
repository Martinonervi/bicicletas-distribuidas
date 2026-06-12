use actix::{Actor, Context, Handler, Message};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::io::AsyncWriteExt;
use serde::{Serialize, Deserialize};
use tipos::{BiciId, AlquilerId};

// mensajes que el coordinador le manda al ConexionActor para responderle a la app

#[derive(Message, Serialize)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub struct AlquilerOk {
    pub bici_id: BiciId,
    pub token: String,
}

#[derive(Message, Serialize)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub struct AlquilerError {
    pub motivo: String,
}

#[derive(Message, Serialize)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub struct DevolucionOk {
    pub monto: f64,
}

#[derive(Message, Serialize)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub struct DisponibilidadRes {
    pub estaciones: Vec<String>, // placeholder, después tiparlo bien
}


pub struct ConexionActor {
    writer: OwnedWriteHalf,
}

impl ConexionActor {
    pub fn new(writer: OwnedWriteHalf) -> Self {
        Self { writer }
    }
}

impl Actor for ConexionActor {
    type Context = Context<Self>;
}


impl Handler<AlquilerOk> for ConexionActor {
    type Result = ();
    fn handle(&mut self, msg: AlquilerOk, _ctx: &mut Context<Self>) {
        // serializar y escribir al socket
    }
}

impl Handler<AlquilerError> for ConexionActor {
    type Result = ();
    fn handle(&mut self, msg: AlquilerError, _ctx: &mut Context<Self>) {
        // serializar y escribir al socket
    }
}

impl Handler<DevolucionOk> for ConexionActor {
    type Result = ();
    fn handle(&mut self, msg: DevolucionOk, _ctx: &mut Context<Self>) {
        // serializar y escribir al socket
    }
}

impl Handler<DisponibilidadRes> for ConexionActor {
    type Result = ();
    fn handle(&mut self, msg: DisponibilidadRes, _ctx: &mut Context<Self>) {
        //serializar y escribir al socket
    }
}
