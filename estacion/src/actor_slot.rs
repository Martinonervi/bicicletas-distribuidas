use actix::{Actor, Context, Handler, Message, MessageResult, Addr, AsyncContext};
use tipos::AlquilerId;
use crate::actor_coordinador::*;
pub enum EstadoSlot {
    Disponible,
    EnTransaccion,
    Alquilada,
}

pub struct ActorSlot {
    slot_id: u32,
    bici_id: Option<u32>,
    estado: EstadoSlot,
    addr_coord: Addr<ActorCoordinador>
}

impl ActorSlot {
    pub fn new(slot_id: u32, bici_id: u32, addr_coord: Addr<ActorCoordinador>) -> Self {
        Self { slot_id, bici_id: Some(bici_id), estado: EstadoSlot::Disponible, addr_coord }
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

#[derive(Message)]
#[rtype(result = "()")]
pub struct CommitSlot {
    pub alquiler_id: u32
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct AbortSlot {
    pub bici_id: u32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct LiberarSlot {
    pub bici_id: u32,
}


//le llega PrepareSlot, si esta libre le manda SlotListo, sino SlotOcupado
impl Handler<PrepareSlot> for ActorSlot {
    type Result = ();

    fn handle(&mut self, msg: PrepareSlot, ctx: &mut Context<Self>) -> Self::Result {
        match self.estado {
            EstadoSlot::Disponible => {
                self.estado = EstadoSlot::EnTransaccion;
                self.addr_coord.do_send(SlotListo{alquiler_id: msg.alquiler_id, addr_slot: ctx.address()});
            }
            _ => self.addr_coord.do_send(SlotOcupado{alquiler_id: msg.alquiler_id, addr_slot: ctx.address()})

        }
    }
}

impl Handler<CommitSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _msg: CommitSlot, _ctx: &mut Context<Self>) {
        self.bici_id = None;
        self.estado = EstadoSlot::Alquilada;
    }
}

impl Handler<AbortSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _msg: AbortSlot, _ctx: &mut Context<Self>) {
        self.estado = EstadoSlot::Disponible;
    }
}

impl Handler<LiberarSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, msg: LiberarSlot, _ctx: &mut Context<Self>) {
        self.bici_id = Some(msg.bici_id);
        self.estado = EstadoSlot::Disponible;
    }
}
