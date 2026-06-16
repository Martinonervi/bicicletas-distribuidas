use crate::actor_coordinador::*;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use tipos::AlquilerId;

/// Estado interno de un slot físico de la estación.
pub enum EstadoSlot {
    /// El slot tiene una bici disponible para alquilar.
    Disponible,
    /// El slot está participando en una transacción 2PC.
    EnTransaccion,
    /// La bici fue alquilada y el slot quedó vacío.
    Alquilada,
}

/// Actor que representa un slot físico de la estación.
/// Participa en el protocolo 2PC respondiendo al coordinador.
pub struct ActorSlot {
    estado: EstadoSlot,
    addr_coord: Addr<ActorCoordinador>,
}

impl ActorSlot {
    /// Crea un nuevo slot en estado disponible.
    ///
    /// # Argumentos
    /// - `addr_coord`: dirección del coordinador al que reportar los resultados del 2PC.
    ///
    /// # Retorna
    /// - [`ActorSlot`]: slot listo para iniciar.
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

/// Mensaje 2PC: el coordinador le pide al slot que se prepare para el alquiler.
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

/// Mensaje 2PC: confirma el alquiler y marca el slot como ocupado.
#[derive(Message)]
#[rtype(result = "()")]
pub struct CommitSlot;

impl Handler<CommitSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _: CommitSlot, _ctx: &mut Context<Self>) {
        self.estado = EstadoSlot::Alquilada;
    }
}

/// Mensaje 2PC: aborta la transacción y libera el slot.
#[derive(Message)]
#[rtype(result = "()")]
pub struct AbortSlot;

impl Handler<AbortSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _msg: AbortSlot, _ctx: &mut Context<Self>) {
        self.estado = EstadoSlot::Disponible;
    }
}

/// Libera el slot al recibir una devolución de bici.
#[derive(Message)]
#[rtype(result = "()")]
pub struct LiberarSlot;

impl Handler<LiberarSlot> for ActorSlot {
    type Result = ();
    fn handle(&mut self, _msg: LiberarSlot, _ctx: &mut Context<Self>) {
        self.estado = EstadoSlot::Disponible;
    }
}
