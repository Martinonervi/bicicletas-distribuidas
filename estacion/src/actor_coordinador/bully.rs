use super::*;
use crate::actor_conexion::EnviarRespuesta;
use crate::actor_red::{CerrarConexionesPersistentes, EstablecerConexionesPersistentes, MsgRed};
use actix::{AsyncContext, Context, Handler};
use std::time::{Duration, Instant};
use tipos::{BullyMsg, EstacionId, InfoEstacion, RespEstacion};

impl ActorCoordinador {
    /// Envía un mensaje Bully a la estación con el ID indicado, si la conoce.
    ///
    /// # Argumentos
    /// - `dest_id`: identificador de la estación destino.
    /// - `msg`: mensaje Bully a enviar.
    pub fn enviar_bully(&self, dest_id: EstacionId, msg: BullyMsg) {
        if let Some(est) = self
            .estaciones_conocidas
            .iter()
            .find(|e| e.estacion_id == dest_id)
        {
            self.red_addr.do_send(MsgRed::EnviarBully {
                dest_addr: est.addr.clone(),
                msg,
            });
        }
    }

    /// Inicia una elección Bully: avisa a las estaciones mayores y, si no hay,
    /// asume el liderazgo.
    ///
    /// # Argumentos
    /// - `ctx`: contexto del actor, usado para programar el timeout de elección.
    pub fn iniciar_eleccion(&mut self, ctx: &mut Context<Self>) {
        if self.en_eleccion {
            return;
        }
        self.log_global.info(&format!(
            "ESTACION {}: iniciando elección",
            self.estacion_id
        ));
        self.en_eleccion = true;
        let mayores: Vec<EstacionId> = self
            .estaciones_conocidas
            .iter()
            .filter(|e| e.estacion_id > self.estacion_id)
            .map(|e| e.estacion_id)
            .collect();

        if mayores.is_empty() {
            self.asumir_liderazgo();
            return;
        }
        for id in mayores {
            self.enviar_bully(
                id,
                BullyMsg::Election {
                    estacion_id: self.estacion_id,
                },
            );
        }
        ctx.run_later(Duration::from_secs(3), |act, _| {
            if act.en_eleccion {
                act.asumir_liderazgo();
            }
        });
    }

    /// Convierte esta estación en líder: anuncia el coordinador, abre conexiones
    /// persistentes y atiende las consultas que quedaron pendientes.
    pub fn asumir_liderazgo(&mut self) {
        self.log_global.info(&format!(
            "ESTACION {}: soy el nuevo líder",
            self.estacion_id
        ));
        self.en_eleccion = false;
        self.rol_estacion = RolEstacion::Lider;
        let info = self.info_propia();
        self.cache_estaciones.insert(self.estacion_id, info);
        let addrs: Vec<String> = self
            .estaciones_conocidas
            .iter()
            .map(|e| e.addr.clone())
            .collect();
        self.red_addr
            .do_send(EstablecerConexionesPersistentes(addrs));
        let ids: Vec<EstacionId> = self
            .estaciones_conocidas
            .iter()
            .map(|e| e.estacion_id)
            .collect();
        for id in ids {
            self.enviar_bully(
                id,
                BullyMsg::Coordinator {
                    lider_id: self.estacion_id,
                },
            );
        }
        let estaciones: Vec<InfoEstacion> = self.cache_estaciones.values().cloned().collect();
        while let Some(resp_addr) = self.consultas_pendientes.pop_front() {
            resp_addr.do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes {
                estaciones: estaciones.clone(),
            }));
        }
    }

    /// Procesa un mensaje `Election`: si el emisor es menor, responde `Ok` e inicia
    /// su propia elección.
    ///
    /// # Argumentos
    /// - `estacion_id`: identificador de la estación que inició la elección.
    /// - `ctx`: contexto del actor.
    fn handle_election(&mut self, estacion_id: EstacionId, ctx: &mut Context<Self>) {
        if estacion_id < self.estacion_id {
            self.enviar_bully(
                estacion_id,
                BullyMsg::Ok {
                    estacion_id: self.estacion_id,
                },
            );
            self.iniciar_eleccion(ctx);
        }
    }

    /// Procesa un mensaje `Coordinator`: registra al nuevo líder y le reenvía las
    /// devoluciones y consultas que estaban pendientes.
    ///
    /// # Argumentos
    /// - `lider_id`: identificador del nuevo líder.
    fn handle_coordinator(&mut self, lider_id: EstacionId) {
        self.log_global.info(&format!(
            "ESTACION {}: nuevo líder es {}",
            self.estacion_id, lider_id
        ));
        self.en_eleccion = false;
        self.red_addr.do_send(CerrarConexionesPersistentes);
        self.rol_estacion = RolEstacion::Normal {
            lider_id: Some(lider_id),
        };
        self.last_heartbeat = Instant::now();
        self.actualizar_estado();
        while let Some(bici_id) = self.devoluciones_pendientes.pop_front() {
            self.enviar_bully(lider_id, BullyMsg::DevolverBiciRemota { bici_id });
        }
        for _ in 0..self.consultas_pendientes.len() {
            self.enviar_bully(
                lider_id,
                BullyMsg::ConsultarDisponibilidad {
                    estacion_id: self.estacion_id,
                },
            );
        }
    }

    /// Procesa un `ActualizarEstado`: refresca el caché del líder y reintenta las
    /// devoluciones que habían quedado sin dueño.
    ///
    /// # Argumentos
    /// - `info`: estado actualizado de una estación.
    fn handle_actualizar_estado(&mut self, info: InfoEstacion) {
        self.cache_estaciones.insert(info.station_id, info);
        let pendientes = std::mem::take(&mut self.devoluciones_pendientes_lider);
        for bici_id in pendientes {
            self.lider_cobrar_remota(bici_id);
        }
    }

    /// Procesa una `ConsultarDisponibilidad`: si es líder, responde con el estado
    /// de todas las estaciones del caché.
    ///
    /// # Argumentos
    /// - `estacion_id`: identificador de la estación que consulta.
    fn handle_consultar_disponibilidad(&mut self, estacion_id: EstacionId) {
        let RolEstacion::Lider = self.rol_estacion else {
            return;
        };
        let estaciones: Vec<InfoEstacion> = self.cache_estaciones.values().cloned().collect();
        self.enviar_bully(estacion_id, BullyMsg::RespDisponibilidad { estaciones });
    }

    /// Procesa una `RespDisponibilidad`: actualiza el caché y responde a la consulta
    /// pendiente del cliente.
    ///
    /// # Argumentos
    /// - `estaciones`: estado de las estaciones recibido del líder.
    fn handle_resp_disponibilidad(&mut self, estaciones: Vec<InfoEstacion>) {
        for info in &estaciones {
            self.cache_estaciones.insert(info.station_id, info.clone());
        }
        if let Some(resp_addr) = self.consultas_pendientes.pop_front() {
            resp_addr.do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes {
                estaciones,
            }));
        }
    }

    /// Procesa una `DevolverBiciRemota`: si es líder, dispara el cobro de la bici.
    ///
    /// # Argumentos
    /// - `bici_id`: bici devuelta en otra estación.
    fn handle_devolver_remota(&mut self, bici_id: tipos::BiciId) {
        let RolEstacion::Lider = self.rol_estacion else {
            return;
        };
        self.lider_cobrar_remota(bici_id);
    }

    /// Procesa un `AlquilerCerrado`: cierra el alquiler local, notifica al cliente
    /// y actualiza el estado.
    ///
    /// # Argumentos
    /// - `bici_id`: bici cuyo alquiler cerró el líder.
    /// - `monto`: monto cobrado por el líder.
    fn handle_alquiler_cerrado(&mut self, bici_id: tipos::BiciId, monto: f64) {
        if let Some(alquiler) = self.alquileres_activos.remove(&bici_id) {
            self.estado_local.eliminar_alquiler(bici_id);
            println!(
                "AlquilerCerrado: bici {} cerrada por líder, monto ${:.2}",
                bici_id, monto
            );
            if let Some(resp_addr) = alquiler.resp_addr {
                resp_addr.do_send(EnviarRespuesta(RespEstacion::DevolucionOk { monto }));
            }
            self.actualizar_estado();
        }
    }
}

impl Handler<IncomingBully> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: IncomingBully, ctx: &mut Context<Self>) {
        match msg.0 {
            BullyMsg::Election { estacion_id } => self.handle_election(estacion_id, ctx),
            BullyMsg::Ok { .. } => self.en_eleccion = false,
            BullyMsg::Coordinator { lider_id } => self.handle_coordinator(lider_id),
            BullyMsg::Heartbeat { .. } => self.last_heartbeat = Instant::now(),
            BullyMsg::ActualizarEstado { info } => self.handle_actualizar_estado(info),
            BullyMsg::ConsultarDisponibilidad { estacion_id } => {
                self.handle_consultar_disponibilidad(estacion_id)
            }
            BullyMsg::RespDisponibilidad { estaciones } => {
                self.handle_resp_disponibilidad(estaciones)
            }
            BullyMsg::DevolverBiciRemota { bici_id } => self.handle_devolver_remota(bici_id),
            BullyMsg::AlquilerCerrado { bici_id, monto } => {
                self.handle_alquiler_cerrado(bici_id, monto)
            }
        }
    }
}
