use actix::{Context, Handler};
use std::time::Duration;
use tipos::RespEstacion;
use crate::actor_slot::*;
use crate::actor_red::{MsgPagos, MsgRed};
use crate::actor_conexion::EnviarRespuesta;
use super::*;

const TIMEOUT_2PC_SECS: u64 = 10;

impl Handler<SolicitarAlquiler> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SolicitarAlquiler, ctx: &mut Context<Self>) {
        let Some(Some(bici_id)) = self.slots_estado.get(&msg.slot_id).copied() else {
            msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "slot sin bici disponible".to_string(),
            }));
            return;
        };

        if self.alquileres_activos.contains_key(&bici_id) {
            msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "bici ya tiene un alquiler activo".to_string(),
            }));
            return;
        }

        let Some(slot_addr) = self.slots.get(&msg.slot_id) else {
            msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "slot no disponible".to_string(),
            }));
            return;
        };

        let alquiler_id = self.proximo_alquiler_id;
        self.proximo_alquiler_id += 1;

        let pagos_pendiente = self.pagos_online;
        let estado_commit = EstadoCommit {
            slot_id: msg.slot_id,
            bici_id,
            user_id: msg.user_id,
            slot_listo: false,
            pagos_listo: false,
            pagos_pendiente,
            token: None,
            resp_addr: msg.resp_addr.clone(),
        };
        self.alquileres_pendientes.insert(alquiler_id, estado_commit);

        slot_addr.do_send(PrepareSlot {
            alquiler_id,
            user_id: msg.user_id,
            bici_id,
        });

        if pagos_pendiente {
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::PreAutorizar {
                alquiler_id,
                user_id: msg.user_id,
                monto: 100.0,
            }));
        }

        // por si pagos cae durante el 2PCommit
        ctx.run_later(Duration::from_secs(TIMEOUT_2PC_SECS), move |act, _ctx| {
            let Some(estado) = act.alquileres_pendientes.remove(&alquiler_id) else { return };
            if estado.slot_listo {
                if let Some(slot_addr) = act.slots.get(&estado.slot_id) {
                    slot_addr.do_send(AbortSlot { bici_id: estado.bici_id });
                }
            }
            if let Some(token) = estado.token {
                act.red_addr.do_send(MsgRed::Pagos(MsgPagos::Revertir { token }));
            }
            estado.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "timeout en transaccion".to_string(),
            }));
        });
    }
}

impl Handler<SlotListo> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SlotListo, _ctx: &mut Context<Self>) {
        if let Some(estado) = self.alquileres_pendientes.get_mut(&msg.alquiler_id) {
            estado.slot_listo = true;
            let listo = !estado.pagos_pendiente || estado.pagos_listo;
            if !listo { return; }
        } else {
            msg.addr_slot.do_send(AbortSlot { bici_id: 0 });
            return;
        }
        if let Some(estado) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            self.commit_2pc(msg.alquiler_id, estado, msg.addr_slot);
        }
    }
}

impl Handler<SlotOcupado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: SlotOcupado, _ctx: &mut Context<Self>) {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(token) = estado_commit.token {
                self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Revertir { token }));
            }
            estado_commit.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "el slot esta ocupado".to_string(),
            }));
        }
    }
}

impl Handler<PagosOk> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: PagosOk, _ctx: &mut Context<Self>) {
        if let Some(estado) = self.alquileres_pendientes.get_mut(&msg.alquiler_id) {
            estado.pagos_listo = true;
            estado.token = Some(msg.token.clone());
            if !estado.slot_listo { return; }
        } else {
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Revertir { token: msg.token }));
            return;
        }
        if let Some(estado) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if let Some(slot_addr) = self.slots.get(&estado.slot_id).cloned() {
                self.commit_2pc(msg.alquiler_id, estado, slot_addr);
            }
        }
    }
}

impl Handler<PagosRechazado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: PagosRechazado, _ctx: &mut Context<Self>) {
        if let Some(estado_commit) = self.alquileres_pendientes.remove(&msg.alquiler_id) {
            if estado_commit.slot_listo {
                if let Some(slot_addr) = self.slots.get(&estado_commit.slot_id) {
                    slot_addr.do_send(AbortSlot { bici_id: estado_commit.bici_id });
                }
            }
            estado_commit.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "preaut pago rechazada".to_string(),
            }));
        }
    }
}
