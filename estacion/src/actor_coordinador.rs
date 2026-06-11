use std::collections::HashMap;
use actix::{Actor, Context, Handler, Message, MessageResult, Addr, AsyncContext};
use tokio::sync::mpsc::Sender;
use crate::actor_slot::*;
use crate::actor_red::MsgPagos;
use tipos::{EstacionId, SlotId, AlquilerId, BiciId, UserId};
use crate::config::EstacionConfig;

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
    ubicacion: (f64, f64),
    slots: HashMap<SlotId, Addr<ActorSlot>>, //slot_id address_slot
    slots_disponibles: HashMap<SlotId, Addr<ActorSlot>>,
    alquileres_activos: HashMap<BiciId, AlquilerInfo>,
    alquileres_pendientes: HashMap<AlquilerId, EstadoCommit>,
    red_tx: Sender<MsgPagos>,
    //cache: ... ,
    rol_estacion: RolEstacion,
    proximo_alquiler_id: u32
}

impl ActorCoordinador {
    pub fn new(cfg: EstacionConfig, red_tx: Sender<MsgPagos>) -> Self {
        let slots_config = cfg.slots.iter().map(|s| (s.slot_id, s.bici_id)).collect();
        Self {
            estacion_id: cfg.estacion_id,
            slots_config,
            ubicacion: cfg.ubicacion,
            slots: HashMap::new(),
            slots_disponibles: HashMap::new(),
            alquileres_activos: HashMap::new(),
            alquileres_pendientes: HashMap::new(),
            red_tx,
            rol_estacion: RolEstacion::Normal,
            proximo_alquiler_id: 0,
        }
    }
}

impl Actor for ActorCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        for (slot_id, bici_id) in &self.slots_config {
            let addr = ActorSlot::new(*slot_id, *bici_id, ctx.address()).start();
            self.slots.insert(*slot_id, addr.clone());
            self.slots_disponibles.insert(*slot_id, addr);
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SolicitarAlquiler {
    pub user_id: UserId,
    pub slot_id: SlotId,
    pub bici_id: BiciId,
}

impl Handler<SolicitarAlquiler> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SolicitarAlquiler, ctx: &mut Context<Self>) -> Self::Result {
        //me tendria q fijar si ya tiene alquileres (preguntarle al lider supongo)
        // Me fijo si el slot esta en disponibles
        let Some(slot_addr) = self.slots_disponibles.remove(&msg.slot_id) else {
            return;
        };

        let alquiler_id = self.proximo_alquiler_id;
        self.proximo_alquiler_id += 1;

        let estado_commit = EstadoCommit {
            slot_id: msg.slot_id,
            bici_id: msg.bici_id,
            user_id: msg.user_id,
            slot_listo: false,
            pagos_listo: false,
            token: None,
        };
        self.alquileres_pendientes.insert(alquiler_id, estado_commit);

        //hago commit 2P
        slot_addr.do_send( PrepareSlot {
            alquiler_id,
            user_id: msg.user_id,
            bici_id: msg.bici_id,
        });

        //le mando a pagos
        let _ = self.red_tx.try_send(MsgPagos::PreAutorizar {
            alquiler_id,
            user_id: msg.user_id,
            monto: 100.0, // monto fijo por ahora
        });

    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotListo {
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
        } else {
            // fue abortado, tengo que revertir el slot
            //if let Some(slot_addr) = self.slots.get(&msg.slot_id) { // tengo q agregar slot_id al msj
             //   slot_addr.do_send(AbortSlot { bici_id: 0 });
           // }
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotOcupado {
    pub alquiler_id: AlquilerId,
}
impl Handler<SlotOcupado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SlotOcupado, ctx: &mut Context<Self>)  {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(slot_addr) = self.slots.get(&estado_commit.slot_id) {
                self.slots_disponibles.insert(estado_commit.slot_id.clone(), slot_addr.clone());
            }
            if let Some(token) = estado_commit.token {
                let _ = self.red_tx.try_send(MsgPagos::Revertir { token });
            }
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosOk {
    pub alquiler_id: AlquilerId,
    pub token: String
}
impl Handler<PagosOk> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: PagosOk, ctx: &mut Context<Self>)  {
        if let Some(estado) = self.alquileres_pendientes.get_mut(&msg.alquiler_id) {
            estado.pagos_listo = true;
            estado.token = Some(msg.token.clone());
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
        } else {
            // try send me devuelve result, y el compilador quiere q lo maneje, por eso el let
            let _ = self.red_tx.try_send(MsgPagos::Revertir { token: msg.token });
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosRechazado {
    pub alquiler_id: AlquilerId,
}
impl Handler<PagosRechazado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: PagosRechazado, ctx: &mut Context<Self>)  {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(slot_addr) = self.slots.get(&estado_commit.slot_id) {
                slot_addr.do_send(AbortSlot {bici_id: estado_commit.bici_id});
                self.slots_disponibles.insert(estado_commit.slot_id, slot_addr.clone());
            }
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct BiciDetectada {
    pub slot_id: SlotId,
    pub bici_id: BiciId,
}

impl Handler<BiciDetectada> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: BiciDetectada, ctx: &mut Context<Self>)  {
        let Some(alquiler) = self.alquileres_activos.remove(&msg.bici_id) else {
            // TODO: consultar al líder (devolución cross-station, día 3)
            return;
        };
        //por cuestiones fisicas voy a asumir que el slot esta libre

        let Some(slot_addr) = self.slots.get(&msg.slot_id) else { return };
        slot_addr.do_send(LiberarSlot {bici_id: msg.bici_id});
        //tengo que cobrarle al usuario
        let _ = self.red_tx.try_send(MsgPagos::Cobrar {
            token: alquiler.token,
            monto_real: 50.0,
        });
    }
}