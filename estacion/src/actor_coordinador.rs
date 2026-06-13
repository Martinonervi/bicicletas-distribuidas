use std::collections::HashMap;
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use tokio::sync::mpsc::Sender;
use crate::actor_slot::*;
use crate::actor_red::MsgPagos;
use tipos::{EstacionId, SlotId, AlquilerId, BiciId, UserId, RespEstacion};
use crate::config::EstacionConfig;
use crate::actor_conexion::{ConexionActor, EnviarRespuesta};

struct AlquilerInfo {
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
    token: Option<String>,
    pub resp_addr: Addr<ConexionActor>,
}

pub struct ActorCoordinador {
    estacion_id: EstacionId,
    slots_config: Vec<(SlotId, BiciId)>,
    ubicacion: (f64, f64),
    slots: HashMap<SlotId, Addr<ActorSlot>>, //slot_id address_slot
    //saque slots disponibles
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
            alquileres_activos: HashMap::new(),
            alquileres_pendientes: HashMap::new(),
            red_tx,
            rol_estacion: RolEstacion::Normal,
            proximo_alquiler_id: 0,
        }
    }

    fn commit_2pc(&mut self, alquiler_id: AlquilerId, estado: EstadoCommit, slot_addr: Addr<ActorSlot>) {
        //commit slot
        slot_addr.do_send(CommitSlot { alquiler_id });
        //commit pagos
        let _ = self.red_tx.try_send(MsgPagos::Commit { alquiler_id });

        let token = estado.token.unwrap();
        self.alquileres_activos.insert(estado.bici_id, AlquilerInfo {
            token: token.clone(),
            user_id: estado.user_id,
        });

        //le aviso al usuario
        estado.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerOk {
            bici_id: estado.bici_id,
            token_preauth: token,
            inicio: "now".to_string(),
        }));
        println!("usuario a reservado bici: {}", estado.bici_id);
    }
}

impl Actor for ActorCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        for (slot_id, bici_id) in &self.slots_config {
            let addr = ActorSlot::new(*slot_id, *bici_id, ctx.address()).start();
            self.slots.insert(*slot_id, addr.clone());
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SolicitarAlquiler {
    pub user_id: UserId,
    pub slot_id: SlotId,
    pub bici_id: BiciId,
    pub resp_addr: Addr<ConexionActor>,
}

impl Handler<SolicitarAlquiler> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SolicitarAlquiler, ctx: &mut Context<Self>) -> Self::Result {
        if self.alquileres_activos.contains_key(&msg.bici_id) {
            msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "bici ya tiene un alquiler activo".to_string(),
            }));
            return;
        }
        let Some(slot_addr) = self.slots.get(&msg.slot_id) else {
            msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "bici no encontrada en esta estacion".to_string(),
            }));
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
            resp_addr: msg.resp_addr.clone(),
        };
        self.alquileres_pendientes.insert(alquiler_id, estado_commit);

        //hago commit 2P
        //slot
        slot_addr.do_send(PrepareSlot {
            alquiler_id,
            user_id: msg.user_id,
            bici_id: msg.bici_id,
        });

        //pagos
        let _ = self.red_tx.try_send(MsgPagos::PreAutorizar {
            alquiler_id,
            user_id: msg.user_id,
            monto: 100.0, // monto fijo por ahora, en un futuro tiempo tmb
        });
    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotListo {
    pub alquiler_id: AlquilerId,
    pub addr_slot: Addr<ActorSlot>,
}
impl Handler<SlotListo> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SlotListo, ctx: &mut Context<Self>) {
        if let Some(estado) = self.alquileres_pendientes.get_mut(&msg.alquiler_id) {
            estado.slot_listo = true;
            if !estado.pagos_listo { //si falta pagos return
                return;
            }
        } else {
            //si alquiler no existe significa que me llego un PagosAbort antes
            // tengo que avisarle al slot
            msg.addr_slot.do_send(AbortSlot { bici_id: 0 });
            return;
        }
        //Commit 2P listo
        if let Some(estado) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            self.commit_2pc(msg.alquiler_id, estado, msg.addr_slot);
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotOcupado {
    pub alquiler_id: AlquilerId,
    pub addr_slot: Addr<ActorSlot>,
}
impl Handler<SlotOcupado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SlotOcupado, ctx: &mut Context<Self>) {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(token) = estado_commit.token {
                let _ = self.red_tx.try_send(MsgPagos::Revertir { token });
            }
            estado_commit.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "el slot esta ocupado".to_string(),
            }));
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
    fn handle(&mut self, msg: PagosOk, ctx: &mut Context<Self>) {
        if let Some(estado) = self.alquileres_pendientes.get_mut(&msg.alquiler_id) {
            estado.pagos_listo = true;
            estado.token = Some(msg.token.clone());
            if !estado.slot_listo {
                return; // todavía falta slot
            }
        } else {
            // SlotOcupado llegó antes que PagosOk: revertir el token que acaba de llegar
            let _ = self.red_tx.try_send(MsgPagos::Revertir { token: msg.token });
            return;
        }

        //commit 2P
        if let Some(estado) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(slot_addr) = self.slots.get(&estado.slot_id).cloned() {
                self.commit_2pc(msg.alquiler_id, estado, slot_addr);
            }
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
    fn handle(&mut self, msg: PagosRechazado, ctx: &mut Context<Self>) {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if estado_commit.slot_listo {
                if let Some(slot_addr) = self.slots.get(&estado_commit.slot_id) {
                    slot_addr.do_send(AbortSlot { bici_id: estado_commit.bici_id });
                }
            }
            // le aviso al usuario
            estado_commit.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "preaut pago rechazada".to_string(),
            }));
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")]
pub struct DevolverBici {
    pub bici_id: BiciId,
    pub resp_addr: Addr<ConexionActor>,
}

impl Handler<DevolverBici> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: DevolverBici, ctx: &mut Context<Self>) {
        let Some(alquiler) = self.alquileres_activos.remove(&msg.bici_id) else {
            msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "no hay alquiler activo para esa bici".to_string(),
            }));
            return;
        };

        let monto = 50.0; // TODO: calcular según tiempo
        let _ = self.red_tx.try_send(MsgPagos::Cobrar {
            token: alquiler.token,
            monto_real: monto,
        });
        msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::DevolucionOk { monto }));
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
    fn handle(&mut self, msg: BiciDetectada, ctx: &mut Context<Self>) {
        let Some(alquiler) = self.alquileres_activos.remove(&msg.bici_id) else {
            // TODO: consultar al líder (devolución cross-station, día 3)
            return;
        };
        //por cuestiones fisicas voy a asumir que el slot esta libre

        let Some(slot_addr) = self.slots.get(&msg.slot_id) else { return };
        slot_addr.do_send(LiberarSlot { bici_id: msg.bici_id });
        //tengo que cobrarle al usuario
        let _ = self.red_tx.try_send(MsgPagos::Cobrar {
            token: alquiler.token,
            monto_real: 50.0,
        });
    }
}
