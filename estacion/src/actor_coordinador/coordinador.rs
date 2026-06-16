use crate::actor_conexion::{ConexionActor, EnviarRespuesta};
use crate::actor_red::{ActorRed, MsgPagos, MsgRed};
use crate::actor_slot::*;
use crate::config::{EstacionConfig, InfoEstacionConfig};
use crate::estado_local::{AlquilerPersistido, EstadoLocal};
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};
use std::time::{SystemTime, UNIX_EPOCH};
use tipos::{
    ALQUILERES_POR_ESTACION, AlquilerId, BiciId, BullyMsg, EstacionId, INTERVALO_MONITOR_SECS,
    InfoEstacion, MONTO_PREAUTH, PENALIDAD_ROBO, RespEstacion, SlotId, TARIFA_POR_MINUTO,
    TIMEOUT_ALQUILER_SECS, UserId,
};

pub(super) struct AlquilerInfo {
    pub(super) token: Option<String>,
    pub(super) user_id: UserId,
    pub(super) inicio: Instant,
    pub(super) timestamp_inicio: u64,
    pub(super) resp_addr: Option<Addr<ConexionActor>>,
}

pub(super) enum RolEstacion {
    Lider,
    Normal { lider_id: Option<EstacionId> },
}

pub(super) struct EstadoCommit {
    pub(super) slot_id: SlotId,
    pub(super) bici_id: BiciId,
    pub(super) user_id: UserId,
    pub(super) slot_listo: bool,
    pub(super) pagos_listo: bool,
    pub(super) pagos_pendiente: bool,
    pub(super) token: Option<String>,
    pub(super) resp_addr: Addr<ConexionActor>,
}

pub struct ActorCoordinador {
    // identidad
    pub(super) estacion_id: EstacionId,
    pub(super) ubicacion: (f64, f64),
    // slots
    pub(super) slots_config: Vec<(SlotId, BiciId)>,
    pub(super) slots_estado: HashMap<SlotId, Option<BiciId>>,
    pub(super) slots: HashMap<SlotId, Addr<ActorSlot>>,
    // alquileres
    pub(super) alquileres_activos: HashMap<BiciId, AlquilerInfo>,
    pub(super) alquileres_pendientes: HashMap<AlquilerId, EstadoCommit>,
    pub(super) proximo_alquiler_id: u32,
    // red
    pub(super) red_addr: Addr<ActorRed>,
    pub(super) pagos_online: bool,
    pub(super) offline: bool,
    // otras estaciones
    pub(super) estaciones_conocidas: Vec<InfoEstacionConfig>,
    pub(super) cache_estaciones: HashMap<EstacionId, InfoEstacion>,
    // pendientes
    pub(super) consultas_pendientes: VecDeque<Addr<ConexionActor>>,
    pub(super) devoluciones_pendientes: VecDeque<BiciId>,
    pub(super) devoluciones_pendientes_lider: Vec<BiciId>,
    // Bully/lider
    pub(super) rol_estacion: RolEstacion,
    pub(super) en_eleccion: bool,
    pub(super) last_heartbeat: Instant,
    //persistencia
    pub estado_local: EstadoLocal,
}

impl ActorCoordinador {
    pub fn new(cfg: EstacionConfig, red_addr: Addr<ActorRed>) -> Self {
        let slots_config: Vec<(SlotId, BiciId)> =
            cfg.slots.iter().map(|s| (s.slot_id, s.bici_id)).collect();

        let estado_local = EstadoLocal::new(cfg.estacion_id);
        let (alquileres_persistidos, slots_persistidos) = estado_local.leer_estado();
        let mut alquileres_activos = HashMap::new();
        let ahora_unix = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs(),
            Err(_) => 0,
        };
        for (_, pers) in alquileres_persistidos.into_iter() {
            let elapsed = ahora_unix.saturating_sub(pers.inicio);
            let inicio = Instant::now() - Duration::from_secs(elapsed);
            alquileres_activos.insert(
                pers.bici_id,
                AlquilerInfo {
                    token: pers.token_preauth.clone(),
                    user_id: pers.user_id,
                    inicio,
                    timestamp_inicio: pers.inicio,
                    resp_addr: None,
                },
            );
        }

        // Si existe estado previo usamos los slots persistidos, sino inicializamos desde config
        let slots_estado = match slots_persistidos {
            Some(slots) => slots,
            None => slots_config
                .iter()
                .map(|&(slot_id, bici_id)| (slot_id, Some(bici_id)))
                .collect(),
        };

        Self {
            estacion_id: cfg.estacion_id,
            ubicacion: cfg.ubicacion,
            slots_config,
            slots_estado,
            slots: HashMap::new(),
            alquileres_activos,
            alquileres_pendientes: HashMap::new(),
            proximo_alquiler_id: cfg.estacion_id * ALQUILERES_POR_ESTACION,
            red_addr,
            pagos_online: false,
            offline: false,
            estaciones_conocidas: cfg.estaciones,
            cache_estaciones: HashMap::new(),
            consultas_pendientes: VecDeque::new(),
            devoluciones_pendientes: VecDeque::new(),
            devoluciones_pendientes_lider: Vec::new(),
            rol_estacion: RolEstacion::Normal { lider_id: None },
            en_eleccion: false,
            last_heartbeat: Instant::now(),
            estado_local,
        }
    }

    #[allow(clippy::manual_unwrap_or_default)]
    pub(super) fn commit_2pc(
        &mut self,
        alquiler_id: AlquilerId,
        estado: EstadoCommit,
        slot_addr: Addr<ActorSlot>,
    ) {
        slot_addr.do_send(CommitSlot);
        if estado.pagos_pendiente {
            self.red_addr
                .do_send(MsgRed::Pagos(MsgPagos::Commit { alquiler_id }));
        }
        self.slots_estado.insert(estado.slot_id, None);
        self.estado_local.guardar_slots(&self.slots_estado);
        let token_preauth = match estado.token.clone() {
            Some(t) => t,
            None => String::new(),
        };
        let timestamp_inicio = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs(),
            Err(_) => 0,
        };

        self.estado_local.registrar_alquiler(AlquilerPersistido {
            id: alquiler_id,
            user_id: estado.user_id,
            bici_id: estado.bici_id,
            slot_id: estado.slot_id,
            inicio: timestamp_inicio,
            token_preauth: estado.token.clone(),
        });

        self.alquileres_activos.insert(
            estado.bici_id,
            AlquilerInfo {
                token: estado.token,
                user_id: estado.user_id,
                inicio: Instant::now(),
                timestamp_inicio,
                resp_addr: Some(estado.resp_addr.clone()),
            },
        );
        estado
            .resp_addr
            .do_send(EnviarRespuesta(RespEstacion::AlquilerOk {
                bici_id: estado.bici_id,
                token_preauth,
            }));
        println!("usuario reservó bici: {}", estado.bici_id);
        self.actualizar_estado();
    }

    pub(super) fn info_propia(&self) -> InfoEstacion {
        let bicis_disponibles: Vec<(SlotId, BiciId)> = self
            .slots_estado
            .iter()
            .filter_map(|(slot_id, opt)| opt.map(|bici_id| (*slot_id, bici_id)))
            .filter(|(_, bici_id)| !self.alquileres_activos.contains_key(bici_id))
            .collect();
        let slots_libres = self
            .slots_estado
            .values()
            .filter(|opt| opt.is_none())
            .count();
        let alquileres: Vec<(BiciId, Option<String>, UserId, u64)> = self
            .alquileres_activos
            .iter()
            .map(|(bici_id, info)| {
                (
                    *bici_id,
                    info.token.clone(),
                    info.user_id,
                    info.timestamp_inicio,
                )
            })
            .collect();
        InfoEstacion {
            station_id: self.estacion_id,
            ubicacion: self.ubicacion,
            bicis_disponibles,
            slots_libres,
            alquileres_activos: alquileres,
        }
    }

    pub(super) fn calcular_monto(inicio: Instant) -> f64 {
        let minutos = inicio.elapsed().as_secs() / 60;
        (minutos as f64) * TARIFA_POR_MINUTO
    }

    fn calcular_monto_desde_timestamp(timestamp_inicio: u64) -> f64 {
        let ahora = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs(),
            Err(_) => 0,
        };
        let minutos = ahora.saturating_sub(timestamp_inicio) / 60;
        (minutos as f64) * TARIFA_POR_MINUTO
    }

    pub(super) fn procesar_devolucion_remota(&mut self, bici_id: BiciId) {
        match self.rol_estacion {
            RolEstacion::Lider => {
                self.lider_cobrar_remota(bici_id);
            }
            RolEstacion::Normal {
                lider_id: Some(lider_id),
            } => {
                self.enviar_bully(lider_id, BullyMsg::DevolverBiciRemota { bici_id });
            }
            RolEstacion::Normal { lider_id: None } => {
                self.devoluciones_pendientes.push_back(bici_id);
            }
        }
    }

    pub(super) fn lider_cobrar_remota(&mut self, bici_id: BiciId) {
        let dueno = self.cache_estaciones.values().find_map(|info| {
            info.alquileres_activos
                .iter()
                .find(|(b, _, _, _)| *b == bici_id)
                .map(|(_, token, user_id, ts)| (info.station_id, token.clone(), *user_id, *ts))
        });
        let Some((estacion_id, token, user_id, timestamp_inicio)) = dueno else {
            println!(
                "DevolverBiciRemota: no se encontró dueño para bici {}, guardando pendiente",
                bici_id
            );
            self.devoluciones_pendientes_lider.push(bici_id);
            return;
        };
        let monto = Self::calcular_monto_desde_timestamp(timestamp_inicio);
        self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
            token,
            user_id,
            monto_real: monto,
        }));
        println!(
            "Líder: cobrando alquiler remoto bici {} (dueña {}) monto ${:.2}",
            bici_id, estacion_id, monto
        );
        if let Some(info) = self.cache_estaciones.get_mut(&estacion_id) {
            info.alquileres_activos.retain(|(b, _, _, _)| *b != bici_id);
        }
        if estacion_id == self.estacion_id {
            self.estado_local.eliminar_alquiler(bici_id);
            if let Some(alquiler) = self.alquileres_activos.remove(&bici_id)
                && let Some(resp_addr) = alquiler.resp_addr {
                resp_addr.do_send(EnviarRespuesta(RespEstacion::DevolucionOk { monto }));
            }
        } else {
            self.enviar_bully(estacion_id, BullyMsg::AlquilerCerrado { bici_id, monto });
        }
    }

    pub(super) fn actualizar_estado(&mut self) {
        let info = self.info_propia();
        match self.rol_estacion {
            RolEstacion::Lider => {
                self.cache_estaciones.insert(self.estacion_id, info);
            }
            RolEstacion::Normal {
                lider_id: Some(lider_id),
            } => {
                self.enviar_bully(lider_id, BullyMsg::ActualizarEstado { info });
            }
            _ => {}
        }
    }
}

impl ActorCoordinador {
    pub(super) fn timeout_2pc(&mut self, alquiler_id: AlquilerId) {
        let Some(estado) = self.alquileres_pendientes.remove(&alquiler_id) else {
            return;
        };
        if estado.slot_listo && let Some(slot_addr) = self.slots.get(&estado.slot_id) {
            slot_addr.do_send(AbortSlot);
        }
        if let Some(token) = estado.token {
            self.red_addr
                .do_send(MsgRed::Pagos(MsgPagos::Revertir { token }));
        }
        estado
            .resp_addr
            .do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "timeout en transaccion".to_string(),
            }));
    }

    pub(super) fn iniciar_2pc(&self, alquiler_id: AlquilerId, estado: &EstadoCommit) {
        if let Some(slot_addr) = self.slots.get(&estado.slot_id) {
            slot_addr.do_send(PrepareSlot {
                alquiler_id,
                user_id: estado.user_id,
                bici_id: estado.bici_id,
            });
        }
        if estado.pagos_pendiente {
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::PreAutorizar {
                alquiler_id,
                user_id: estado.user_id,
                monto: MONTO_PREAUTH,
            }));
        }
    }

    fn monitorear_vencidos(&mut self) {
        let vencidos: Vec<BiciId> = self
            .alquileres_activos
            .iter()
            .filter(|(_, info)| info.inicio.elapsed() > Duration::from_secs(TIMEOUT_ALQUILER_SECS))
            .map(|(bici_id, _)| *bici_id)
            .collect();
        for bici_id in vencidos {
            if let Some(alquiler) = self.alquileres_activos.remove(&bici_id) {
                self.estado_local.eliminar_alquiler(bici_id);
                println!(
                    "Alquiler vencido: bici {} cobrando penalidad ${:.2}",
                    bici_id, PENALIDAD_ROBO
                );
                self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
                    token: alquiler.token,
                    user_id: alquiler.user_id,
                    monto_real: PENALIDAD_ROBO,
                }));
                if let Some(resp_addr) = alquiler.resp_addr {
                    resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                        motivo: format!("alquiler vencido, penalidad ${:.2}", PENALIDAD_ROBO),
                    }));
                }
            }
        }
        self.actualizar_estado();
    }

    fn tick_heartbeat(&mut self, ctx: &mut Context<Self>) {
        match self.rol_estacion {
            RolEstacion::Lider => {
                let ids: Vec<EstacionId> = self
                    .estaciones_conocidas
                    .iter()
                    .map(|e| e.estacion_id)
                    .collect();
                for id in ids {
                    self.enviar_bully(
                        id,
                        BullyMsg::Heartbeat {
                            estacion_id: self.estacion_id,
                        },
                    );
                }
            }
            RolEstacion::Normal { .. } => {
                if !self.en_eleccion && self.last_heartbeat.elapsed() > Duration::from_secs(5) {
                    self.iniciar_eleccion(ctx);
                }
            }
        }
    }
}

impl Actor for ActorCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        for (slot_id, _) in &self.slots_config {
            let addr = ActorSlot::new(ctx.address()).start();
            self.slots.insert(*slot_id, addr);
        }
        self.iniciar_eleccion(ctx);
        // ejecuta una vez
        ctx.run_later(Duration::from_secs(4), |act, _| act.actualizar_estado());
        // ejecuta varias veces
        ctx.run_interval(Duration::from_secs(INTERVALO_MONITOR_SECS), |act, _| {
            act.monitorear_vencidos()
        });
        ctx.run_interval(Duration::from_secs(2), |act, ctx| act.tick_heartbeat(ctx));
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SolicitarAlquiler {
    pub user_id: UserId,
    pub slot_id: SlotId,
    pub resp_addr: Addr<ConexionActor>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotListo {
    pub alquiler_id: AlquilerId,
    pub addr_slot: Addr<ActorSlot>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SlotOcupado {
    pub alquiler_id: AlquilerId,
    pub addr_slot: Addr<ActorSlot>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosOk {
    pub alquiler_id: AlquilerId,
    pub token: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosRechazado {
    pub alquiler_id: AlquilerId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct DevolverBici {
    pub bici_id: BiciId,
    pub slot_id: SlotId,
    pub resp_addr: Addr<ConexionActor>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct BiciDetectada {
    pub slot_id: SlotId,
    pub bici_id: BiciId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct IncomingBully(pub BullyMsg);

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarDisponibilidad {
    pub resp_addr: Addr<ConexionActor>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarRol {
    pub resp_addr: Addr<ConexionActor>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EstacionOnline;

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosConectado;

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosDesconectado;

impl Handler<ConsultarDisponibilidad> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: ConsultarDisponibilidad, _ctx: &mut Context<Self>) {
        match self.rol_estacion {
            RolEstacion::Lider => {
                let estaciones: Vec<InfoEstacion> =
                    self.cache_estaciones.values().cloned().collect();
                msg.resp_addr
                    .do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes {
                        estaciones,
                    }));
            }
            RolEstacion::Normal {
                lider_id: Some(lider_id),
            } => {
                if self.offline {
                    let mut cache = self.cache_estaciones.clone();
                    cache.insert(self.estacion_id, self.info_propia());
                    let estaciones: Vec<InfoEstacion> = cache.values().cloned().collect();
                    msg.resp_addr
                        .do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes {
                            estaciones,
                        }));
                } else {
                    self.consultas_pendientes.push_back(msg.resp_addr);
                    self.enviar_bully(
                        lider_id,
                        BullyMsg::ConsultarDisponibilidad {
                            estacion_id: self.estacion_id,
                        },
                    );
                }
            }
            RolEstacion::Normal { lider_id: None } => {
                msg.resp_addr
                    .do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                        motivo: "no hay lider disponible".to_string(),
                    }));
            }
        }
    }
}

impl Handler<ConsultarRol> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: ConsultarRol, _ctx: &mut Context<Self>) {
        let (es_lider, lider_id) = match self.rol_estacion {
            RolEstacion::Lider => (true, Some(self.estacion_id)),
            RolEstacion::Normal { lider_id } => (false, lider_id),
        };
        msg.resp_addr
            .do_send(EnviarRespuesta(RespEstacion::RolRes { es_lider, lider_id }));
    }
}

impl Handler<EstacionOnline> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, _msg: EstacionOnline, ctx: &mut Context<Self>) {
        self.en_eleccion = false;
        self.iniciar_eleccion(ctx);
    }
}

impl Handler<PagosConectado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, _msg: PagosConectado, _ctx: &mut Context<Self>) {
        self.pagos_online = true;
        println!("ESTACION {}: pagos conectado", self.estacion_id);
    }
}

impl Handler<PagosDesconectado> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, _msg: PagosDesconectado, _ctx: &mut Context<Self>) {
        self.pagos_online = false;
        println!("ESTACION {}: pagos desconectado", self.estacion_id);
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct RedOffline(pub bool);

impl Handler<RedOffline> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: RedOffline, _ctx: &mut Context<Self>) {
        self.offline = msg.0;
    }
}
