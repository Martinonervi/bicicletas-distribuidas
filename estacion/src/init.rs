use crate::actor_conexion::ConexionActor;
use crate::actor_coordinador::{ActorCoordinador, BiciDetectada};
use crate::actor_red::{ActorRed, SetOffline};
use crate::config::EstacionConfig;
use actix::{Actor, Addr, AsyncContext};
use logger::Logger;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};

const CMD_OFFLINE: &str = "offline";
const CMD_ONLINE: &str = "online";
const CMD_BICI_DETECTADA: &str = "bici_detectada";

/// Lee y parsea la configuración de la estación desde el archivo JSON indicado por argumento.
///
/// Termina el proceso con código 1 si falta el argumento o el archivo es inválido.
///
/// # Retorna
/// - [`EstacionConfig`]: configuración cargada desde el archivo.
pub fn cargar_config() -> (EstacionConfig, bool) {
    let args: Vec<String> = std::env::args().collect();
    let quiet = args.contains(&"-q".to_string());

    Logger::clear_session_logs(&["estacion.log"]);
    let log_global = Logger::new("estacion.log", quiet);
    if args.len() < 2 {
        log_global.error("Uso: cargo run -- <config.json>");
        std::process::exit(1);
    }
    let contenido = match std::fs::read_to_string(&args[1]) {
        Ok(c) => c,
        Err(e) => {
            log_global.error(&format!("Error leyendo config: {}", e));
            std::process::exit(1);
        }
    };
    match serde_json::from_str(&contenido) {
        Ok(cfg) => (cfg, quiet),
        Err(e) => {
            log_global.error(&format!("Error parseando config: {}", e));
            std::process::exit(1);
        }
    }
}

/// Inicia los actores de la estación y comienza a escuchar conexiones de la app.
///
/// # Argumentos
/// - `cfg`: configuración de la estación.
///
/// # Retorna
/// - [`Addr<ActorCoordinador>`]: dirección del actor coordinador.
/// - [`Addr<ActorRed>`]: dirección del actor de red.
pub async fn levantar(
    cfg: EstacionConfig,
    quiet: bool,
) -> (Addr<ActorCoordinador>, Addr<ActorRed>) {
    let log_global = Arc::new(Logger::new("estacion.log", quiet));

    let pagos_addr = match cfg.pagos_addr.parse() {
        Ok(addr) => addr,
        Err(e) => {
            log_global.error(&format!("Error parseando dirección de pagos: {}", e));
            std::process::exit(1);
        }
    };
    let puerto_app = cfg.puerto_app;
    let puerto_estaciones = cfg.puerto_estaciones;

    let log_coordinador = log_global.clone();
    let log_red = log_global.clone();

    let mut red_slot: Option<Addr<ActorRed>> = None;
    let coord_addr = ActorCoordinador::create(|ctx| {
        let red = ActorRed::new(pagos_addr, puerto_estaciones, ctx.address(), log_red).start();
        red_slot = Some(red.clone());
        ActorCoordinador::new(cfg, red, log_coordinador)
    });
    let red_addr = match red_slot {
        Some(addr) => addr,
        None => {
            log_global.error("Error iniciando actor red");
            std::process::exit(1);
        }
    };

    tokio::spawn(escuchar_app(coord_addr.clone(), puerto_app, log_global));
    (coord_addr, red_addr)
}

/// Escucha comandos por stdin para controlar la estación en tiempo de ejecución.
///
/// Comandos soportados: `offline`, `online`, `bici_detectada <slot_id> <bici_id>`.
///
/// # Argumentos
/// - `coord`: dirección del coordinador al que reenviar comandos.
/// - `red`: dirección de la red para cambiar el estado online/offline.
pub async fn escuchar_stdin(coord: Addr<ActorCoordinador>, red: Addr<ActorRed>, quiet: bool) {
    let log_global = Logger::new("estacion.log", quiet);

    println!("Comandos disponibles:");
    println!("  {}", CMD_OFFLINE);
    println!("  {}", CMD_ONLINE);
    println!("  {} <slot_id> <bici_id>", CMD_BICI_DETECTADA);

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let parts: Vec<&str> = line.split_whitespace().collect();
        match parts.as_slice() {
            [CMD_OFFLINE] => red.do_send(SetOffline(true)),
            [CMD_ONLINE] => red.do_send(SetOffline(false)),
            [_, slot, bici] => {
                if let (Ok(slot_id), Ok(bici_id)) = (slot.parse(), bici.parse()) {
                    coord.do_send(BiciDetectada { slot_id, bici_id });
                } else {
                    log_global.error("Error: <slot_id> y <bici_id> deben ser números enteros.");
                }
            }
            _ => log_global.error(&format!("Comando no reconocido: '{}'", line)),
        }
    }
}

/// Acepta conexiones TCP de la app y crea un `ConexionActor` por cada una.
///
/// # Argumentos
/// - `coord`: dirección del coordinador al que reenviar los mensajes.
/// - `puerto_app`: puerto donde escuchar conexiones de la app.
/// - 'log_global': logger global en estacion.
async fn escuchar_app(coord: Addr<ActorCoordinador>, puerto_app: u16, log_global: Arc<Logger>) {
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", puerto_app)).await {
        Ok(l) => l,
        Err(e) => {
            log_global.error(&format!("Error abriendo puerto app {}: {}", puerto_app, e));
            std::process::exit(1);
        }
    };
    let arbiter = actix::Arbiter::current();
    loop {
        let Ok((socket, _)) = listener.accept().await else {
            log_global.error("Error aceptando conexión app");
            continue;
        };
        let (reader, writer) = socket.into_split();
        let coord = coord.clone();
        let log_clone = log_global.clone();
        arbiter.spawn(async move {
            ConexionActor::new(reader, writer, coord, log_clone).start();
        });
    }
}
