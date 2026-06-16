use crate::actor_coordinador::{
    ActorCoordinador, EstacionOnline, IncomingBully, PagosConectado, PagosDesconectado, PagosOk,
    PagosRechazado, RedOffline,
};
use actix::{Actor, Addr, AsyncContext, Context, Handler, Message};
use logger::Logger;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tipos::{BullyMsg, UserId};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::mpsc::Sender;
use tokio::sync::watch;

/// Mensajes que la estación envía al servicio de pagos.
#[derive(Serialize, Clone)]
#[serde(tag = "tipo")]
pub enum MsgPagos {
    /// Solicita una preautorización (hold) al iniciar un alquiler.
    PreAutorizar {
        alquiler_id: u32,
        user_id: u32,
        monto: f64,
    },
    /// Confirma una preautorización.
    Commit { alquiler_id: u32 },
    /// Cobra el monto real al devolver la bici.
    Cobrar {
        token: Option<String>,
        user_id: UserId,
        monto_real: f64,
    },
    /// Revierte una preautorización ante un aborto.
    Revertir { token: String },
}

/// Respuestas que el servicio de pagos envía de vuelta a la estación.
#[derive(Deserialize)]
#[serde(tag = "tipo")]
enum RespPagos {
    /// La operación de pagos fue exitosa.
    Ok { token: String, alquiler_id: u32 },
    /// La operación de pagos fue rechazada.
    Rechazado { alquiler_id: u32 },
}

/// Mensajes que el coordinador envía al actor de red para que los transmita.
#[derive(Clone, Message)]
#[rtype(result = "()")]
pub enum MsgRed {
    /// Mensaje dirigido al servicio de pagos.
    Pagos(MsgPagos),
    /// Mensaje Bully dirigido a otra estación.
    EnviarBully { dest_addr: String, msg: BullyMsg },
}

/// Mensaje interno: la tarea de pagos se conectó y entrega su canal de envío.
#[derive(Message)]
#[rtype(result = "()")]
struct PagosConectadoInterno {
    tx: Sender<MsgPagos>,
}

/// Mensaje interno: la tarea de pagos se desconectó.
#[derive(Message)]
#[rtype(result = "()")]
struct PagosDesconectadoInterno;

/// Activa (`true`) o desactiva (`false`) el modo offline de la estación.
#[derive(Message)]
#[rtype(result = "()")]
pub struct SetOffline(pub bool);

/// Abre conexiones persistentes hacia las estaciones indicadas (usado por el líder).
#[derive(Message)]
#[rtype(result = "()")]
pub struct EstablecerConexionesPersistentes(pub Vec<String>);

/// Cierra todas las conexiones persistentes abiertas.
#[derive(Message)]
#[rtype(result = "()")]
pub struct CerrarConexionesPersistentes;

/// Actor que maneja toda la comunicación de red de la estación:
/// pagos, mensajes Bully y conexiones persistentes con el líder.
pub struct ActorRed {
    pagos_addr: SocketAddr,
    puerto_bully: u16,
    coord_addr: Addr<ActorCoordinador>,
    pagos_tx: Option<Sender<MsgPagos>>,
    cola_pendiente: Vec<MsgPagos>,
    offline_tx: watch::Sender<bool>,
    conexiones_lider: HashMap<String, Sender<String>>,
    pub log_global: Arc<Logger>,
}

impl ActorRed {
    /// Crea el actor de red con la configuración de conexiones.
    ///
    /// # Argumentos
    /// - `pagos_addr`: dirección del servicio de pagos.
    /// - `puerto_bully`: puerto donde escuchar mensajes de otras estaciones.
    /// - `coord_addr`: dirección del coordinador al que reenviar los mensajes recibidos.
    ///
    /// # Retorna
    /// - [`ActorRed`]: actor de red listo para iniciar.
    pub fn new(
        pagos_addr: SocketAddr,
        puerto_bully: u16,
        coord_addr: Addr<ActorCoordinador>,
        log_global: Arc<Logger>,
    ) -> Self {
        Self {
            pagos_addr,
            puerto_bully,
            coord_addr,
            log_global,
            pagos_tx: None,
            cola_pendiente: Vec::new(),
            offline_tx: watch::channel(false).0,
            conexiones_lider: HashMap::new(),
        }
    }
}

/// Acepta conexiones de otras estaciones y reenvía los mensajes Bully al coordinador.
///
/// # Argumentos
/// - `puerto_bully`: puerto donde escuchar mensajes de otras estaciones.
/// - `coord`: dirección del coordinador al que reenviar los mensajes.
/// - `offline`: bandera compartida; si está activa, se descartan los mensajes entrantes.
/// - 'log_global': logger global en estacion.
async fn tarea_bully(
    puerto_bully: u16,
    coord: Addr<ActorCoordinador>,
    offline: watch::Receiver<bool>,
    log_global: Arc<Logger>,
) {
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", puerto_bully)).await {
        Ok(listener) => listener,
        Err(e) => {
            log_global.error(&format!(
                "Error abriendo puerto bully {}: {}",
                puerto_bully, e
            ));
            std::process::exit(1);
        }
    };
    log_global.info(&format!("Escuchando bully en puerto {}", puerto_bully));
    loop {
        let Ok((socket, _)) = listener.accept().await else {
            log_global.error("Error aceptando conexión bully");
            continue;
        };
        let coord = coord.clone();
        let offline = offline.clone();
        let log = log_global.clone();

        tokio::spawn(async move {
            let mut lines = tokio::io::BufReader::new(socket).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if *offline.borrow() {
                    continue;
                }
                match serde_json::from_str::<tipos::BullyMsg>(&line) {
                    Ok(msg) => coord.do_send(IncomingBully(msg)),
                    Err(e) => log.error(&format!("Error deserializando bully: {e}")),
                }
            }
        });
    }
}

/// Lee las respuestas del servicio de pagos y las reenvía al coordinador.
///
/// # Argumentos
/// - `reader`: mitad de lectura del socket con pagos.
/// - `coord`: dirección del coordinador al que reenviar las respuestas.
/// - 'log_global': logger global en estacion.
async fn leer_respuestas_pagos(
    reader: OwnedReadHalf,
    coord: Addr<ActorCoordinador>,
    log_global: Arc<Logger>,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        match serde_json::from_str::<RespPagos>(&line) {
            Ok(RespPagos::Ok { token, alquiler_id }) => {
                coord.do_send(PagosOk { alquiler_id, token });
            }
            Ok(RespPagos::Rechazado { alquiler_id, .. }) => {
                coord.do_send(PagosRechazado { alquiler_id });
            }
            Err(e) => log_global.error(&format!("Error deserializando pagos: {e}")),
        }
    }
}

/// Maneja una conexión activa con pagos: envía los mensajes encolados y lee respuestas.
///
/// # Argumentos
/// - `stream`: socket TCP conectado a pagos.
/// - `coord`: dirección del coordinador.
/// - `red_self`: dirección del propio actor de red, para notificar conexión/desconexión.
/// - 'log_global': logger global en estacion.
async fn manejar_conexion_pagos(
    stream: TcpStream,
    coord: Addr<ActorCoordinador>,
    red_self: Addr<ActorRed>,
    log_global: Arc<Logger>,
) {
    let (pagos_tx, mut pagos_rx) = tokio::sync::mpsc::channel::<MsgPagos>(64);
    red_self.do_send(PagosConectadoInterno { tx: pagos_tx });

    let (reader, mut writer) = stream.into_split();
    let log = log_global.clone();

    let mut read_handle = tokio::spawn(leer_respuestas_pagos(reader, coord, log));

    loop {
        tokio::select! { // select! espera a que cualquiera de los dos futures avance, ejecuta ese bloque, y vuelve al loop.
            msg_opt = pagos_rx.recv() => {
                let Some(msg) = msg_opt else { break; };

                let Ok(json) = serde_json::to_string(&msg) else {
                    log_global.error("Error serializando mensaje a pagos");
                    continue;
                };
                if writer.write_all(format!("{}\n", json).as_bytes()).await.is_err() {
                    log_global.error("Error escribiendo a pagos");
                    break;
                }
            }
            //si la tarea termina hace break
            _ = &mut read_handle => { break; }
        }
    }
    read_handle.abort();
    red_self.do_send(PagosDesconectadoInterno);
}

/// Mantiene una conexión TCP persistente hacia otra estación y le envía los mensajes
/// que llegan por el canal.
///
/// # Argumentos
/// - `dest_addr`: dirección de la estación destino.
/// - `rx`: canal por el que llegan los mensajes ya serializados a enviar.
async fn tarea_conexion_persistente(
    dest_addr: String,
    mut rx: tokio::sync::mpsc::Receiver<String>,
) {
    let Ok(mut stream) = TcpStream::connect(&dest_addr).await else {
        return;
    };
    while let Some(json) = rx.recv().await {
        if stream
            .write_all(format!("{}\n", json).as_bytes())
            .await
            .is_err()
        {
            return;
        }
    }
}

/// Intenta conectarse al servicio de pagos y maneja la conexión si tiene éxito.
///
/// # Argumentos
/// - `pagos_addr`: dirección del servicio de pagos.
/// - `coord`: dirección del coordinador.
/// - `red_self`: dirección del propio actor de red.
/// - 'log_global': logger global en estacion.
async fn conectar_pagos(
    pagos_addr: SocketAddr,
    coord: Addr<ActorCoordinador>,
    red_self: Addr<ActorRed>,
    log_global: Arc<Logger>,
) {
    let log = log_global.clone();
    match TcpStream::connect(pagos_addr).await {
        Ok(stream) => manejar_conexion_pagos(stream, coord, red_self, log).await,
        Err(e) => log_global.error(&format!("No se pudo conectar a pagos: {e}")),
    }
}

impl Actor for ActorRed {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Context<Self>) {
        let log_bully = self.log_global.clone();
        let log_pagos = self.log_global.clone();

        tokio::spawn(tarea_bully(
            self.puerto_bully,
            self.coord_addr.clone(),
            self.offline_tx.subscribe(),
            log_bully,
        ));
        tokio::spawn(conectar_pagos(
            self.pagos_addr,
            self.coord_addr.clone(),
            ctx.address(),
            log_pagos,
        ));
    }
}

impl Handler<PagosConectadoInterno> for ActorRed {
    type Result = ();
    fn handle(&mut self, msg: PagosConectadoInterno, _ctx: &mut Context<Self>) {
        self.pagos_tx = Some(msg.tx);
        let cola = std::mem::take(&mut self.cola_pendiente);
        if let Some(tx) = self.pagos_tx.as_ref() {
            for queued in cola {
                let _ = tx.try_send(queued);
            }
        }
        self.coord_addr.do_send(PagosConectado);
    }
}

impl Handler<PagosDesconectadoInterno> for ActorRed {
    type Result = ();
    fn handle(&mut self, _msg: PagosDesconectadoInterno, _ctx: &mut Context<Self>) {
        self.pagos_tx = None;
        self.coord_addr.do_send(PagosDesconectado);
    }
}

impl Handler<MsgRed> for ActorRed {
    type Result = ();

    fn handle(&mut self, msg: MsgRed, ctx: &mut Context<Self>) {
        if *self.offline_tx.borrow() {
            if let MsgRed::Pagos(msg_pagos) = msg {
                self.cola_pendiente.push(msg_pagos);
            }
            return;
        }
        match msg {
            MsgRed::Pagos(msg_pagos) => {
                let sent = match self.pagos_tx.as_ref() {
                    Some(tx) => tx.try_send(msg_pagos.clone()).is_ok(),
                    None => false,
                };
                if !sent {
                    let pagos_addr = self.pagos_addr;
                    let coord = self.coord_addr.clone();
                    let log = self.log_global.clone();
                    let red = ctx.address();

                    tokio::spawn(conectar_pagos(pagos_addr, coord, red, log));
                    self.cola_pendiente.push(msg_pagos);
                }
            }
            MsgRed::EnviarBully { dest_addr, msg } => {
                let es_mensaje_lider = matches!(
                    msg,
                    BullyMsg::Heartbeat { .. }
                        | BullyMsg::ActualizarEstado { .. }
                        | BullyMsg::RespDisponibilidad { .. }
                        | BullyMsg::AlquilerCerrado { .. }
                        | BullyMsg::DevolverBiciRemota { .. }
                );
                let Ok(json) = serde_json::to_string(&msg) else {
                    self.log_global.error("Error serializando mensaje bully");
                    return;
                };
                if es_mensaje_lider {
                    let tx_viva = match self.conexiones_lider.get(&dest_addr) {
                        Some(tx) => tx.try_send(json.clone()).is_ok(),
                        None => false,
                    };
                    if !tx_viva {
                        let (tx, rx) = tokio::sync::mpsc::channel(64);
                        let _ = tx.try_send(json);
                        tokio::spawn(tarea_conexion_persistente(dest_addr.clone(), rx));
                        self.conexiones_lider.insert(dest_addr, tx);
                    }
                } else {
                    tokio::spawn(async move {
                        if let Ok(mut stream) = TcpStream::connect(&dest_addr).await {
                            let _ = stream.write_all(format!("{}\n", json).as_bytes()).await;
                        }
                    });
                }
            }
        }
    }
}

impl Handler<EstablecerConexionesPersistentes> for ActorRed {
    type Result = ();
    fn handle(&mut self, msg: EstablecerConexionesPersistentes, _ctx: &mut Context<Self>) {
        self.conexiones_lider.clear();
        for addr in msg.0 {
            let (tx, rx) = tokio::sync::mpsc::channel(64);
            tokio::spawn(tarea_conexion_persistente(addr.clone(), rx));
            self.conexiones_lider.insert(addr, tx);
        }
    }
}

impl Handler<CerrarConexionesPersistentes> for ActorRed {
    type Result = ();
    fn handle(&mut self, _msg: CerrarConexionesPersistentes, _ctx: &mut Context<Self>) {
        self.conexiones_lider.clear();
    }
}

impl Handler<SetOffline> for ActorRed {
    type Result = ();
    fn handle(&mut self, msg: SetOffline, _ctx: &mut Context<Self>) {
        let _ = self.offline_tx.send(msg.0);
        self.coord_addr.do_send(RedOffline(msg.0));
        if msg.0 {
            self.coord_addr.do_send(PagosDesconectado);
            self.log_global.warning("Estación OFFLINE");
        } else {
            if self.pagos_tx.is_some() {
                self.coord_addr.do_send(PagosConectado);
                let cola = std::mem::take(&mut self.cola_pendiente);
                if let Some(tx) = self.pagos_tx.as_ref() {
                    for queued in cola {
                        let _ = tx.try_send(queued);
                    }
                }
            } else if !self.cola_pendiente.is_empty() {
                let pagos_addr = self.pagos_addr;
                let coord = self.coord_addr.clone();
                let red = _ctx.address();
                let log = self.log_global.clone();

                tokio::spawn(conectar_pagos(pagos_addr, coord, red, log));
            }
            self.coord_addr.do_send(EstacionOnline);
            self.log_global.info("Estación ONLINE");
        }
    }
}
