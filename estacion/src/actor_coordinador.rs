use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use crate::actor_slot::*;
use crate::actor_red::{ActorRed, MsgPagos, MsgRed};
use tipos::{EstacionId, SlotId, AlquilerId, BiciId, UserId, RespEstacion, BullyMsg, InfoEstacion, ALQUILERES_POR_ESTACION, TIMEOUT_ALQUILER_SECS, INTERVALO_MONITOR_SECS, TARIFA_POR_MINUTO, PENALIDAD_ROBO};
use std::time::{SystemTime, UNIX_EPOCH};
use crate::config::{EstacionConfig, InfoEstacionConfig};
use crate::actor_conexion::{ConexionActor, EnviarRespuesta};
struct AlquilerInfo {
    token: Option<String>,
    user_id: UserId,
    inicio: Instant,
    timestamp_inicio: u64,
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
    pagos_pendiente: bool, // false = offline, no esperamos respuesta de pagos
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
    red_addr: Addr<ActorRed>,
    estaciones_conocidas: Vec<InfoEstacionConfig>,
    cache_estaciones: HashMap<EstacionId, InfoEstacion>,
    consultas_pendientes: VecDeque<Addr<ConexionActor>>,
    devoluciones_pendientes: VecDeque<BiciId>,
    pagos_online: bool,
    rol_estacion: RolEstacion,
    proximo_alquiler_id: u32,
    en_eleccion: bool,
    last_heartbeat: Instant,
}

impl ActorCoordinador {
    pub fn new(cfg: EstacionConfig, red_addr: Addr<ActorRed>) -> Self {
        let slots_config = cfg.slots.iter().map(|s| (s.slot_id, s.bici_id)).collect();
        Self {
            estacion_id: cfg.estacion_id,
            slots_config,
            ubicacion: cfg.ubicacion,
            slots: HashMap::new(),
            alquileres_activos: HashMap::new(),
            alquileres_pendientes: HashMap::new(),
            red_addr,
            estaciones_conocidas: cfg.estaciones,
            cache_estaciones: HashMap::new(),
            consultas_pendientes: VecDeque::new(),
            devoluciones_pendientes: VecDeque::new(),
            pagos_online: false,
            rol_estacion: RolEstacion::Normal { lider_id: None },
            proximo_alquiler_id: cfg.estacion_id * ALQUILERES_POR_ESTACION,
            en_eleccion: false,
            last_heartbeat: Instant::now(),
        }
    }

    fn enviar_bully(&self, dest_id: EstacionId, msg: BullyMsg) {
        if let Some(est) = self.estaciones_conocidas.iter().find(|e| e.estacion_id == dest_id) {
            self.red_addr.do_send(MsgRed::EnviarBully {
                dest_addr: est.addr.clone(),
                msg,
            });
        }
    }

    fn iniciar_eleccion(&mut self, ctx: &mut Context<Self>) {
        if self.en_eleccion { return; }
        println!("ESTACION {}: iniciando elección", self.estacion_id);
        self.en_eleccion = true;
        let mayores: Vec<EstacionId> = self.estaciones_conocidas.iter()
            .filter(|e| e.estacion_id > self.estacion_id)
            .map(|e| e.estacion_id)
            .collect();

        if mayores.is_empty() {
            self.asumir_liderazgo();
            return;
        }
        for id in mayores {
            self.enviar_bully(id, BullyMsg::Election { estacion_id: self.estacion_id });
        }
        ctx.run_later(Duration::from_secs(3), |act, _ctx| {
            if act.en_eleccion {
                act.asumir_liderazgo();
            }
        });
    }

    fn asumir_liderazgo(&mut self) {
        println!("ESTACION {}: soy el nuevo líder", self.estacion_id);
        self.en_eleccion = false;
        self.rol_estacion = RolEstacion::Lider;
        // cargar el propio estado en el cache
        let info = self.info_propia();
        self.cache_estaciones.insert(self.estacion_id, info);
        let ids: Vec<EstacionId> = self.estaciones_conocidas.iter()
            .map(|e| e.estacion_id)
            .collect();
        for id in ids {
            self.enviar_bully(id, BullyMsg::Coordinator { lider_id: self.estacion_id });
        }
    }

    fn commit_2pc(&mut self, alquiler_id: AlquilerId, estado: EstadoCommit, slot_addr: Addr<ActorSlot>) {
        slot_addr.do_send(CommitSlot { alquiler_id });
        if estado.pagos_pendiente {
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Commit { alquiler_id }));
        }

        let token_preauth = estado.token.clone().unwrap_or_default();
        let timestamp_inicio = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        self.alquileres_activos.insert(estado.bici_id, AlquilerInfo {
            token: estado.token,
            user_id: estado.user_id,
            inicio: Instant::now(),
            timestamp_inicio,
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
        let bicis_disponibles: Vec<BiciId> = self.slots_config.iter()
            .map(|(_, bici_id)| *bici_id)
            .filter(|bici_id| !self.alquileres_activos.contains_key(bici_id))
            .collect();
        let alquileres: Vec<(BiciId, Option<String>, UserId, u64)> = self.alquileres_activos.iter()
            .map(|(bici_id, info)| (*bici_id, info.token.clone(), info.user_id, info.timestamp_inicio))
            .collect();
        InfoEstacion {
            station_id: self.estacion_id,
            ubicacion: self.ubicacion,
            bicis_disponibles,
            slots_libres: self.slots.len() - self.alquileres_activos.len(),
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
            println!("DevolverBiciRemota: no se encontró dueño para bici {}", bici_id);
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
            self.alquileres_activos.remove(&bici_id);
        } else {
            self.enviar_bully(estacion_id, BullyMsg::AlquilerCerrado { bici_id });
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

        // mandar estado al lider una vez que se resuelva la eleccion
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
                    println!("Alquiler vencido: bici {} cobrando penalidad ${:.2}", bici_id, PENALIDAD_ROBO);
                    act.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
                        token: alquiler.token,
                        user_id: alquiler.user_id,
                        monto_real: PENALIDAD_ROBO,
                    }));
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

        let pagos_pendiente = self.pagos_online;
        let estado_commit = EstadoCommit {
            slot_id: msg.slot_id,
            bici_id: msg.bici_id,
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
            bici_id: msg.bici_id,
        });

        if pagos_pendiente {
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::PreAutorizar {
                alquiler_id,
                user_id: msg.user_id,
                monto: 100.0,
            }));
        }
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
            let listo = !estado.pagos_pendiente || estado.pagos_listo;
            if !listo { return; }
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
                self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Revertir { token }));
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
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Revertir { token: msg.token }));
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
    pub slot_id: SlotId,
    pub resp_addr: Addr<ConexionActor>,
}

impl Handler<DevolverBici> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: DevolverBici, _ctx: &mut Context<Self>) {
        let Some(alquiler) = self.alquileres_activos.remove(&msg.bici_id) else {
            msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                motivo: "no hay alquiler activo para esa bici".to_string(),
            }));
            return;
        };

        if let Some(slot_addr) = self.slots.get(&msg.slot_id) {
            slot_addr.do_send(LiberarSlot { bici_id: msg.bici_id });
        }
        let monto = Self::calcular_monto(alquiler.inicio);
        self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
            token: alquiler.token,
            user_id: alquiler.user_id,
            monto_real: monto,
        }));
        msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::DevolucionOk { monto }));
        self.actualizar_estado();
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
        let Some(slot_addr) = self.slots.get(&msg.slot_id) else { return };
        slot_addr.do_send(LiberarSlot { bici_id: msg.bici_id });

        if let Some(alquiler) = self.alquileres_activos.remove(&msg.bici_id) {
            let monto = Self::calcular_monto(alquiler.inicio);
            self.red_addr.do_send(MsgRed::Pagos(MsgPagos::Cobrar {
                token: alquiler.token,
                user_id: alquiler.user_id,
                monto_real: monto,
            }));
            println!("BiciDetectada: cobrando alquiler bici {} monto ${:.2}", msg.bici_id, monto);
            self.actualizar_estado();
        } else {
            println!("BiciDetectada: bici {} es cross-station", msg.bici_id);
            self.actualizar_estado();
            self.procesar_devolucion_remota(msg.bici_id);
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct IncomingBully(pub BullyMsg); //tupla

impl Handler<IncomingBully> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: IncomingBully, ctx: &mut Context<Self>) {
        match msg.0 {
            BullyMsg::Election { estacion_id } => {
                if estacion_id < self.estacion_id {
                    self.enviar_bully(estacion_id, BullyMsg::Ok { estacion_id: self.estacion_id });
                    self.iniciar_eleccion(ctx);
                }
            }
            BullyMsg::Ok { .. } => {
                self.en_eleccion = false;
            }
            BullyMsg::Coordinator { lider_id } => {
                println!("ESTACION {}: nuevo líder es {}", self.estacion_id, lider_id);
                self.en_eleccion = false;
                self.rol_estacion = RolEstacion::Normal { lider_id: Some(lider_id) };
                self.last_heartbeat = Instant::now();
                self.actualizar_estado();
                while let Some(bici_id) = self.devoluciones_pendientes.pop_front() {
                    self.enviar_bully(lider_id, BullyMsg::DevolverBiciRemota { bici_id });
                }
            }
            BullyMsg::Heartbeat { .. } => {
                self.last_heartbeat = Instant::now();
            }
            BullyMsg::ActualizarEstado { info } => {
                self.cache_estaciones.insert(info.station_id, info);
            }
            BullyMsg::ConsultarDisponibilidad { estacion_id } => {
                // solo el lider responde
                let RolEstacion::Lider = self.rol_estacion else { return };
                let estaciones: Vec<InfoEstacion> = self.cache_estaciones.values().cloned().collect();
                self.enviar_bully(estacion_id, BullyMsg::RespDisponibilidad { estaciones });
            }
            BullyMsg::RespDisponibilidad { estaciones } => {
                if let Some(resp_addr) = self.consultas_pendientes.pop_front() {
                    resp_addr.do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes { estaciones }));
                }
            }
            BullyMsg::DevolverBiciRemota { bici_id } => {
                let RolEstacion::Lider = self.rol_estacion else { return };
                self.lider_cobrar_remota(bici_id);
            }
            BullyMsg::AlquilerCerrado { bici_id } => {
                if self.alquileres_activos.remove(&bici_id).is_some() {
                    println!("AlquilerCerrado: bici {} cerrada por líder", bici_id);
                    self.actualizar_estado();
                }
            }
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarDisponibilidad {
    pub resp_addr: Addr<ConexionActor>,
}
impl Handler<ConsultarDisponibilidad> for ActorCoordinador {
    type Result = ();
    fn handle(&mut self, msg: ConsultarDisponibilidad, _ctx: &mut Context<Self>) {
        match self.rol_estacion {
            RolEstacion::Lider => {
                // soy el lider, respondo directo con mi cache
                let estaciones: Vec<InfoEstacion> = self.cache_estaciones.values().cloned().collect();
                msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::DisponibilidadRes { estaciones }));
            }
            RolEstacion::Normal { lider_id: Some(lider_id) } => {
                // guardo el resp_addr y le pregunto al lider
                self.consultas_pendientes.push_back(msg.resp_addr);
                self.enviar_bully(lider_id, BullyMsg::ConsultarDisponibilidad { estacion_id: self.estacion_id });
            }
            RolEstacion::Normal { lider_id: None } => {
                // no hay lider todavia
                msg.resp_addr.do_send(EnviarRespuesta(RespEstacion::AlquilerError {
                    motivo: "no hay lider disponible".to_string(),
                }));
            }
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosConectado;

#[derive(Message)]
#[rtype(result = "()")]
pub struct PagosDesconectado;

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