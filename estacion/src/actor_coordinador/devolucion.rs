use super::*;
use crate::actor_conexion::EnviarRespuesta;
use crate::actor_red::{MsgPagos, MsgRed};
use crate::actor_slot::*;
use actix::{Context, Handler};
use tipos::RespEstacion;

impl Handler<DevolverBici> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: DevolverBici, _ctx: &mut Context<Self>) {
        let Some(alquiler) = self.alquileres_activos.remove(&msg.bici_id) else {
            msg.resp_addr
                .do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                    motivo: "no hay alquiler activo para esa bici".to_string(),
                }));
            return;
        };

        if self.slots_estado.get(&msg.slot_id) != Some(&None) {
            self.alquileres_activos.insert(msg.bici_id, alquiler);
            msg.resp_addr
                .do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                    motivo: "el slot no está libre".to_string(),
                }));
            return;
        }

        if let Some(slot_addr) = self.slots.get(&msg.slot_id) {
            slot_addr.do_send(LiberarSlot);
        }
        self.slots_estado.insert(msg.slot_id, Some(msg.bici_id));
        self.estado_local.guardar_slots(&self.slots_estado);
        let monto = ActorCoordinador::calcular_monto(alquiler.inicio);
        self.estado_local.eliminar_alquiler(msg.bici_id);
        self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
            token: alquiler.token,
            user_id: alquiler.user_id,
            monto_real: monto,
        }));
        println!(
            "Devolución: bici {} user {} monto ${:.2}",
            msg.bici_id, alquiler.user_id, monto
        );
        msg.resp_addr
            .do_send(EnviarRespuesta(RespEstacion::DevolucionOk { monto }));
        self.actualizar_estado();
    }
}

//No funciona cross stations, la consigna dice algo como que detecta la bici
//igua teniendo el de arriba que lo manda el cliente este pierde sentido para mi
impl Handler<BiciDetectada> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: BiciDetectada, _ctx: &mut Context<Self>) {
        let Some(slot_addr) = self.slots.get(&msg.slot_id) else {
            self.log_global.error(&format!(
                "BiciDetectada: slot {} no existe en esta estación",
                msg.slot_id
            ));
            return;
        };

        if self.slots_estado.get(&msg.slot_id) != Some(&None) {
            self.log_global.warning(&format!(
                "BiciDetectada: slot {} ocupado, no se puede aceptar bici {}",
                msg.slot_id, msg.bici_id
            ));
            return;
        }

        slot_addr.do_send(LiberarSlot);
        self.slots_estado.insert(msg.slot_id, Some(msg.bici_id));
        self.estado_local.guardar_slots(&self.slots_estado);

        if let Some(alquiler) = self.alquileres_activos.remove(&msg.bici_id) {
            let monto = ActorCoordinador::calcular_monto(alquiler.inicio);
            self.estado_local.eliminar_alquiler(msg.bici_id);
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
                token: alquiler.token,
                user_id: alquiler.user_id,
                monto_real: monto,
            }));
            println!(
                "BiciDetectada: cobrando alquiler bici {} monto ${:.2}",
                msg.bici_id, monto
            );
            if let Some(resp_addr) = alquiler.resp_addr {
                resp_addr.do_send(EnviarRespuesta(RespEstacion::DevolucionOk { monto }));
            }
            self.actualizar_estado();
        } else {
            println!("BiciDetectada: la bici {} es de otra estacion", msg.bici_id);
            self.actualizar_estado();
            self.procesar_devolucion_remota(msg.bici_id);
        }
    }
}
