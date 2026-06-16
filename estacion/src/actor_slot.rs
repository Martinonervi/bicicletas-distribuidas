use crate::actor_coordinador::*;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use tipos::AlquilerId;
pub enum EstadoSlot {
    Disponible,
    EnTransaccion,
    Alquilada,
}

pub struct ActorSlot {
    estado: EstadoSlot,
    addr_coord: Addr<ActorCoordinador>,
}

impl ActorSlot {
    pub fn new(addr_coord: Addr<ActorCoordinador>) -> Self {
        Self {
            estado: EstadoSlot::Disponible,
            addr_coord,
        }
    }
}

impl Actor for ActorSlot {
    type Context = Context<Self>;
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PrepareSlot {
    pub alquiler_id: AlquilerId,
    pub user_id: u32,
    pub bici_id: u32,
}

impl Handler<PrepareSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, msg: PrepareSlot, ctx: &mut Context<Self>) -> Self::Result {
        match self.estado {
            EstadoSlot::Disponible => {
                self.estado = EstadoSlot::EnTransaccion;
                self.addr_coord.do_send(SlotListo {
                    alquiler_id: msg.alquiler_id,
                    addr_slot: ctx.address(),
                });
            }
            _ => self.addr_coord.do_send(SlotOcupado {
                alquiler_id: msg.alquiler_id,
                addr_slot: ctx.address(),
            }),
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CommitSlot;
impl Handler<CommitSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _: CommitSlot, _ctx: &mut Context<Self>) {
        self.estado = EstadoSlot::Alquilada;
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct AbortSlot;
impl Handler<AbortSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _msg: AbortSlot, _ctx: &mut Context<Self>) {
        self.estado = EstadoSlot::Disponible;
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct LiberarSlot;
impl Handler<LiberarSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _msg: LiberarSlot, _ctx: &mut Context<Self>) {
        self.estado = EstadoSlot::Disponible;
    }
}
