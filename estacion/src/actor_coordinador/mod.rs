mod alquiler;
mod bully;
mod devolucion;

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use crate::actor_slot::*;
use crate::actor_red::{ActorRed, MsgPagos, MsgRed};
use tipos::{EstacionId, SlotId, AlquilerId, BiciId, UserId, RespEstacion, BullyMsg, InfoEstacion, ALQUILERES_POR_ESTACION, TIMEOUT_ALQUILER_SECS, INTERVALO_MONITOR_SECS, TARIFA_POR_MINUTO, PENALIDAD_ROBO};
use std::time::{SystemTime, UNIX_EPOCH};
use crate::config::{EstacionConfig, InfoEstacionConfig};
use crate::actor_conexion::{ConexionActor, EnviarRespuesta};
use crate::estado_local::{EstadoLocal, AlquilerPersistido};

struct AlquilerInfo {
    token: Option<String>,
    user_id: UserId,
    inicio: Instant,
    timestamp_inicio: u64,
    alquiler_id: AlquilerId,
    resp_addr: Option<Addr<ConexionActor>>,
}

enum RolEstacion {
    Lider,
    Normal { lider_id: Option<EstacionId> },
}

struct EstadoCommit {
    slot_id: SlotId,
    bici_id: BiciId,
    user_id: UserId,
    slot_listo: bool,
    pagos_listo: bool,
    pagos_pendiente: bool,
    token: Option<String>,
    pub resp_addr: Addr<ConexionActor>,
}

pub struct ActorCoordinador {
     estacion_id: EstacionId,
     slots_config: Vec<(SlotId, BiciId)>,
     slots_estado: HashMap<SlotId, Option<BiciId>>,
     ubicacion: (f64, f64),
     slots: HashMap<SlotId, Addr<ActorSlot>>,
     alquileres_activos: HashMap<BiciId, AlquilerInfo>,
     alquileres_pendientes: HashMap<AlquilerId, EstadoCommit>,
     red_addr: Addr<ActorRed>,
     estaciones_conocidas: Vec<InfoEstacionConfig>,
     cache_estaciones: HashMap<EstacionId, InfoEstacion>,
     consultas_pendientes: VecDeque<Addr<ConexionActor>>,
     devoluciones_pendientes: VecDeque<BiciId>,
     devoluciones_pendientes_lider: Vec<BiciId>,
     pagos_online: bool,
     offline: bool,
     rol_estacion: RolEstacion,
     proximo_alquiler_id: u32,
     en_eleccion: bool,
     last_heartbeat: Instant,
     pub estado_local: EstadoLocal,
     lamport_clock: u64,
}

impl ActorCoordinador {
    pub fn new(cfg: EstacionConfig, red_addr: Addr<ActorRed>) -> Self {
        let slots_config: Vec<(SlotId, BiciId)> = cfg.slots.iter().map(|s| (s.slot_id, s.bici_id)).collect();
        
        let estado_local = EstadoLocal::new(cfg.estacion_id);
        let lamport_clock = estado_local.obtener_lamport_maximo();
        let (alquileres_persistidos, slots_persistidos) = estado_local.leer_estado();
        let mut alquileres_activos = HashMap::new();
        let ahora_unix = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        for (_, pers) in alquileres_persistidos.into_iter().filter(|(_, p)| p.fin.is_none()) {
            let elapsed = ahora_unix.saturating_sub(pers.inicio);
            let inicio = Instant::now() - Duration::from_secs(elapsed);
            alquileres_activos.insert(pers.bici_id, AlquilerInfo {
                token: pers.token_preauth.clone(),
                user_id: pers.user_id,
                inicio,
                timestamp_inicio: pers.inicio,
                alquiler_id: pers.id,
                resp_addr: None,
            });
        }
        // Si existe estado previo usamos los slots persistidos, si no inicializamos desde config
        let slots_estado = slots_persistidos.unwrap_or_else(|| {
            slots_config.iter().map(|&(slot_id, bici_id)| (slot_id, Some(bici_id))).collect()
        });

        Self {
            estacion_id: cfg.estacion_id,
            slots_config,
            slots_estado,
            ubicacion: cfg.ubicacion,
            slots: HashMap::new(),
            alquileres_activos,
            alquileres_pendientes: HashMap::new(),
            red_addr,
            estaciones_conocidas: cfg.estaciones,
            cache_estaciones: HashMap::new(),
            consultas_pendientes: VecDeque::new(),
            devoluciones_pendientes: VecDeque::new(),
            devoluciones_pendientes_lider: Vec::new(),
            pagos_online: false,
            offline: false,
            rol_estacion: RolEstacion::Normal { lider_id: None },
            proximo_alquiler_id: cfg.estacion_id * ALQUILERES_POR_ESTACION,
            en_eleccion: false,
            last_heartbeat: Instant::now(),
            estado_local,
            lamport_clock,
        }
    }

    pub fn tick_lamport(&mut self) -> u64 {
        self.lamport_clock += 1;
        self.lamport_clock
    }

     fn commit_2pc(&mut self, alquiler_id: AlquilerId, estado: EstadoCommit, slot_addr: Addr<ActorSlot>) {
        slot_addr.do_send(CommitSlot { alquiler_id });
        if estado.pagos_pendiente {
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Commit { alquiler_id }));
        }
        self.slots_estado.insert(estado.slot_id, None);
        self.estado_local.guardar_slots(&self.slots_estado);
        let token_preauth = estado.token.clone().unwrap_or_default();
        let timestamp_inicio = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        
        let lamport = self.tick_lamport();
        self.estado_local.registrar_alquiler(AlquilerPersistido {
            id: alquiler_id,
            user_id: estado.user_id,
            bici_id: estado.bici_id,
            slot_id: estado.slot_id,
            inicio: timestamp_inicio,
            fin: None,
            monto: None,
            token_preauth: estado.token.clone(),
            lamport,
            sincronizado: false,
        });

        self.alquileres_activos.insert(estado.bici_id, AlquilerInfo {
            token: estado.token,
            user_id: estado.user_id,
            inicio: Instant::now(),
            timestamp_inicio,
            alquiler_id,
            resp_addr: Some(estado.resp_addr.clone()),
        });
        estado.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerOk {
            bici_id: estado.bici_id,
            token_preauth,
            inicio: "now".to_string(),
        }));
        println!("usuario reservó bici: {}", estado.bici_id);
        self.actualizar_estado();
    }

     fn info_propia(&self) -> InfoEstacion {
        let bicis_disponibles: Vec<(SlotId, BiciId)> = self.slots_estado.iter()
            .filter_map(|(slot_id, opt)| opt.map(|bici_id| (*slot_id, bici_id)))
            .filter(|(_, bici_id)| !self.alquileres_activos.contains_key(bici_id))
            .collect();
        let slots_libres = self.slots_estado.values().filter(|opt| opt.is_none()).count();
        let alquileres: Vec<(BiciId, Option<String>, UserId, u64)> = self.alquileres_activos.iter()
            .map(|(bici_id, info)| (*bici_id, info.token.clone(), info.user_id, info.timestamp_inicio))
            .collect();
        InfoEstacion {
            station_id: self.estacion_id,
            ubicacion: self.ubicacion,
            bicis_disponibles,
            slots_libres,
            alquileres_activos: alquileres,
        }
    }

     fn calcular_monto(inicio: Instant) -> f64 {
        let minutos = inicio.elapsed().as_secs() / 60;
        (minutos as f64) * TARIFA_POR_MINUTO
    }

     fn calcular_monto_desde_timestamp(timestamp_inicio: u64) -> f64 {
        let ahora = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let minutos = ahora.saturating_sub(timestamp_inicio) / 60;
        (minutos as f64) * TARIFA_POR_MINUTO
    }

     fn procesar_devolucion_remota(&mut self, bici_id: BiciId) {
        match self.rol_estacion {
            RolEstacion::Lider => {
                self.lider_cobrar_remota(bici_id);
            }
            RolEstacion::Normal { lider_id: Some(lider_id) } => {
                self.enviar_bully(lider_id, BullyMsg::DevolverBiciRemota { bici_id });
            }
            RolEstacion::Normal { lider_id: None } => {
                self.devoluciones_pendientes.push_back(bici_id);
            }
        }
    }

     fn lider_cobrar_remota(&mut self, bici_id: BiciId) {
        let dueno = self.cache_estaciones.values()
            .find_map(|info| {
                info.alquileres_activos.iter()
                    .find(|(b, _, _, _)| *b == bici_id)
                    .map(|(_, token, user_id, ts)| (info.station_id, token.clone(), *user_id, *ts))
            });
        let Some((estacion_id, token, user_id, timestamp_inicio)) = dueno else {
            println!("DevolverBiciRemota: no se encontró dueño para bici {}, guardando pendiente", bici_id);
            self.devoluciones_pendientes_lider.push(bici_id);
            return;
        };
        let monto = Self::calcular_monto_desde_timestamp(timestamp_inicio);
        self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
            token,
            user_id,
            monto_real: monto,
        }));
        println!("Líder: cobrando alquiler remoto bici {} (dueña {}) monto ${:.2}", bici_id, estacion_id, monto);
        if let Some(info) = self.cache_estaciones.get_mut(&estacion_id) {
            info.alquileres_activos.retain(|(b, _, _, _)| *b != bici_id);
        }
        if estacion_id == self.estacion_id {
            let lamport = self.tick_lamport();
            let timestamp_fin = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
            self.estado_local.cerrar_alquiler(bici_id, timestamp_fin, monto, lamport);
            if let Some(alquiler) = self.alquileres_activos.remove(&bici_id) {
                if let Some(resp_addr) = alquiler.resp_addr {
                    resp_addr.do_send(EnviarRespuesta(RespEstacion::DevolucionOk { monto }));
                }
            }
        } else {
            self.enviar_bully(estacion_id, BullyMsg::AlquilerCerrado { bici_id, monto });
        }
    }

     fn actualizar_estado(&mut self) {
        let info = self.info_propia();
        match self.rol_estacion {
            RolEstacion::Lider => {
                self.cache_estaciones.insert(self.estacion_id, info);
            }
            RolEstacion::Normal { lider_id: Some(lider_id) } => {
                self.enviar_bully(lider_id, BullyMsg::ActualizarEstado { info });
            }
            _ => {}
        }
    }
}

impl Actor for ActorCoordinador {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        for (slot_id, bici_id) in &self.slots_config {
            let addr = ActorSlot::new(*slot_id, *bici_id, ctx.address()).start();
            self.slots.insert(*slot_id, addr.clone());
        }
        self.iniciar_eleccion(ctx);

        ctx.run_later(Duration::from_secs(4), |act, _ctx| {
            act.actualizar_estado();
        });

        ctx.run_interval(Duration::from_secs(INTERVALO_MONITOR_SECS), |act, _ctx| {
            let vencidos: Vec<BiciId> = act.alquileres_activos.iter()
                .filter(|(_, info)| info.inicio.elapsed() > Duration::from_secs(TIMEOUT_ALQUILER_SECS))
                .map(|(bici_id, _)| *bici_id)
                .collect();
            for bici_id in vencidos {
                if let Some(alquiler) = act.alquileres_activos.remove(&bici_id) {
                    let lamport = act.tick_lamport();
                    let timestamp_fin = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
                    act.estado_local.cerrar_alquiler(bici_id, timestamp_fin, PENALIDAD_ROBO, lamport);
                    println!("Alquiler vencido: bici {} cobrando penalidad ${:.2}", bici_id, PENALIDAD_ROBO);
                    act.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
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
            act.actualizar_estado();
        });

        ctx.run_interval(Duration::from_secs(2), |act, ctx| {
            match act.rol_estacion {
                RolEstacion::Lider => {
                    let ids: Vec<EstacionId> = act.estaciones_conocidas.iter()
                        .map(|e| e.estacion_id)
                        .collect();
                    for id in ids {
                        act.enviar_bully(id, BullyMsg::Heartbeat { estacion_id: act.estacion_id });
                    }
                }
                RolEstacion::Normal { .. } => {
                    if !act.en_eleccion && act.last_heartbeat.elapsed() > Duration::from_secs(5) {
                        act.iniciar_eleccion(ctx);
                    }
                }
            }
        });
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
                let estaciones: Vec<InfoEstacion> = self.cache_estaciones.values().cloned().collect();
                msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes { estaciones }));
            }
            RolEstacion::Normal { lider_id: Some(lider_id) } => {
                if self.offline {
                    let mut cache = self.cache_estaciones.clone();
                    cache.insert(self.estacion_id, self.info_propia());
                    let estaciones: Vec<InfoEstacion> = cache.values().cloned().collect();
                    msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes { estaciones }));
                } else {
                    self.consultas_pendientes.push_back(msg.resp_addr);
                    self.enviar_bully(lider_id, BullyMsg::ConsultarDisponibilidad { estacion_id: self.estacion_id });
                }
            }
            RolEstacion::Normal { lider_id: None } => {
                msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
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
        msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::RolRes { es_lider, lider_id }));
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
