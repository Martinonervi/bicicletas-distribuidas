use std::collections::HashMap;
use actix::{Actor, Context, Handler, Message, MessageResult, Addr, AsyncContext};
use crate::actor_slot::*; //usas crate cuando pertenece a este mismo crate, si es extreno no
use tipos::{EstacionId, SlotId, AlquilerId, BiciId, UserId};

struct AlquilerInfo{
    token: String,
    user_id: UserId,
}

enum RolEstacion {
    Lider,
    Normal
}
struct EstadoCommit {
    slot_id: SlotId,
    bici_id: BiciId,
    user_id: UserId,
    slot_listo: bool,
    pagos_listo: bool,
    //resp_tx: oneshot::Sender<CoordResp>, //para responderle al thread de conexión que tiene el socket con la app
    token: Option<String>
}

pub struct ActorCoordinador {
    estacion_id: EstacionId,
    slots_config: Vec<(SlotId, BiciId)>,
    ubicacion: u32,
    slots: HashMap<SlotId, Addr<ActorSlot>>, //slot_id address_slot
    slots_disponibles: HashMap<SlotId, Addr<ActorSlot>>,
    alquileres_activos: HashMap<BiciId, AlquilerInfo>,
    alquileres_pendientes: HashMap<AlquilerId, EstadoCommit>,
    //actor_red: ....,
    //cache: ... ,
    rol_estacion: RolEstacion
}

impl ActorCoordinador {
    pub fn new(estacion_id: EstacionId, slots_config: Vec<(SlotId, BiciId)>) -> Self {
        Self {
            estacion_id,
            slots_config,
            ubicacion: 0,
            slots: HashMap::new(),
            slots_disponibles: HashMap::new(),
            alquileres_activos: HashMap::new(),
            alquileres_pendientes: HashMap::new(),
            rol_estacion: RolEstacion::Normal,
        }
    }
}

impl Actor for ActorCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        for (slot_id, bici_id) in &self.slots_config {
            let addr = ActorSlot::new(*slot_id, *bici_id, ctx.address()).start();
            self.slots.insert(*slot_id, addr);
        }
    }
}



#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosOk {
    pub alquiler_id: AlquilerId,
    token: String
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosRechazado {
    pub alquiler_id: AlquilerId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotListo {
    pub alquiler_id: AlquilerId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotOcupado {
    pub alquiler_id: AlquilerId,
}

impl Handler<SlotListo> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SlotListo, ctx: &mut Context<Self>)  {
        if let Some(estado) = self.alquileres_pendientes.get_mut(&msg.alquiler_id) {
            estado.slot_listo = true;
            if !estado.pagos_listo {
                return; // todavía falta pagos
            }
        }

        if let Some(estado) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(slot_addr) = self.slots.get(&estado.slot_id) {
                slot_addr.do_send(CommitSlot { alquiler_id: msg.alquiler_id });
            }
            self.alquileres_activos.insert(estado.bici_id, AlquilerInfo {
                token: estado.token.unwrap(),
                user_id: estado.user_id,
            });
        }
    }
}

impl Handler<SlotOcupado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SlotOcupado, ctx: &mut Context<Self>)  {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            // le tengo q avisar a pagos con PagosAbort
        }
    }
}

impl Handler<PagosOk> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: PagosOk, ctx: &mut Context<Self>)  {
        if let Some(estado) = self.alquileres_pendientes.get_mut(&msg.alquiler_id) {
            estado.pagos_listo = true;
            estado.token = Some(msg.token);
            if !estado.slot_listo {
                return; // todavía falta slot
            }
        }

        if let Some(estado) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(slot_addr) = self.slots.get(&estado.slot_id) {
                slot_addr.do_send(CommitSlot { alquiler_id: msg.alquiler_id });
            }
            self.alquileres_activos.insert(estado.bici_id, AlquilerInfo {
                token: estado.token.unwrap(),
                user_id: estado.user_id,
            });
        }
    }
}

impl Handler<PagosRechazado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: PagosRechazado, ctx: &mut Context<Self>)  {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(slot_addr) = self.slots.get(&estado_commit.slot_id) {
                slot_addr.do_send(AbortSlot {bici_id: estado_commit.bici_id});
            }
        }
    }
}