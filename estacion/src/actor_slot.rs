use actix::{Actor, Context, Handler, Message, MessageResult};

pub enum EstadoSlot {
    Disponible,
    EnTransaccion,
    Alquilada,
}

pub struct ActorSlot {
    slot_id: u32,
    bici_id: Option<u32>,
    estado: EstadoSlot,
}

impl ActorSlot {
    pub fn new(slot_id: u32, bici_id: u32) -> Self {
        Self { slot_id, bici_id: Some(bici_id), estado: EstadoSlot::Disponible }
    }
}

impl Actor for ActorSlot {
    type Context = Context<Self>;
}

pub enum SlotResp {
    Listo { alquiler_id: u32 },
    Ocupado { alquiler_id: u32 },
}

#[derive(Message)]
#[rtype(result = "SlotResp")]
pub struct PrepareSlot {
    pub alquiler_id: u32,
    pub user_id: u32,
    pub bici_id: u32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CommitSlot {}

#[derive(Message)]
#[rtype(result = "()")]
pub struct AbortSlot {}

#[derive(Message)]
#[rtype(result = "()")]
pub struct LiberarSlot {
    bici_id: u32,
}

impl Handler<PrepareSlot> for ActorSlot {
    type Result = MessageResult<PrepareSlot>;

    fn handle(&mut self, msg: PrepareSlot, _ctx: &mut Context<Self>) -> Self::Result {
        match self.estado {
            EstadoSlot::Disponible => {
                self.estado = EstadoSlot::EnTransaccion;
                MessageResult(SlotResp::Listo { alquiler_id: msg.alquiler_id })
            }
            _ => MessageResult(SlotResp::Ocupado { alquiler_id: msg.alquiler_id }),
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
