use super::config::EstacionConfig;
use super::init::levantar;
pub use crate::config::SlotConfig;
use crate::{actor_coordinador, config};
pub use actix::Addr;
use logger::Logger;
use std::sync::Arc;
pub use tipos::{MsgApp, RespEstacion};
pub use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
pub use tokio::net::TcpStream;
pub use tokio::time::{Duration, timeout};

pub fn config_test(
    est_id: u32,
    pagos_port: u16,
    app_port: u16,
    bully_port: u16,
    estaciones: Vec<config::InfoEstacionConfig>,
) -> EstacionConfig {
    EstacionConfig {
        estacion_id: est_id,
        ubicacion: (0.0, 0.0),
        puerto_app: app_port,
        puerto_estaciones: bully_port,
        pagos_addr: format!("127.0.0.1:{}", pagos_port),
        slots: vec![
            SlotConfig {
                slot_id: 1,
                bici_id: est_id,
            },
            SlotConfig {
                slot_id: 2,
                bici_id: est_id + 10,
            },
        ],
        estaciones,
    }
}

pub fn peer(est_id: u32, bully_port: u16) -> config::InfoEstacionConfig {
    config::InfoEstacionConfig {
        estacion_id: est_id,
        addr: format!("127.0.0.1:{}", bully_port),
    }
}

pub async fn esperar_puerto(port: u16) {
    for _ in 0..50 {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("el puerto {} no respondió a tiempo", port);
}

pub async fn levantar_pagos(pagos_port: u16) {
    let pagos_addr = format!("127.0.0.1:{}", pagos_port);
    let log_global = Arc::new(Logger::new("estacion.log", false));
    actix::spawn(async move { pagos::run(&pagos_addr, log_global).await });
    esperar_puerto(pagos_port).await;
}

pub async fn levantar_estacion(cfg: EstacionConfig) -> Addr<actor_coordinador::ActorCoordinador> {
    let _ = std::fs::remove_file(format!("estacion/estado_est_{}.json", cfg.estacion_id));
    let app_port = cfg.puerto_app;
    let (coord, _) = levantar(cfg, true).await;
    esperar_puerto(app_port).await;
    coord
}

pub async fn levantar_sistema(est_id: u32, pagos_port: u16, app_port: u16, bully_port: u16) {
    levantar_pagos(pagos_port).await;
    levantar_estacion(config_test(
        est_id,
        pagos_port,
        app_port,
        bully_port,
        vec![],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
}

pub async fn conectar(port: u16) -> (impl AsyncWriteExt + Unpin, impl AsyncBufReadExt + Unpin) {
    let stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("fallo al conectar");
    let (r, w) = tokio::io::split(stream);
    (w, BufReader::new(r))
}

pub async fn mandar(w: &mut (impl AsyncWriteExt + Unpin), msg: &MsgApp) {
    let json = serde_json::to_string(msg).expect("fallo serializando");
    w.write_all(format!("{}\n", json).as_bytes())
        .await
        .expect("fallo al escribir");
}

pub async fn consultar_rol(port: u16) -> (bool, Option<u32>) {
    let (mut w, mut r) = conectar(port).await;
    mandar(&mut w, &MsgApp::ConsultarRol).await;
    match recibir(&mut r).await {
        RespEstacion::RolRes { es_lider, lider_id } => (es_lider, lider_id),
        otro => panic!("esperaba RolRes, got: {:?}", otro),
    }
}

pub async fn recibir(r: &mut (impl AsyncBufReadExt + Unpin)) -> RespEstacion {
    let linea = match timeout(Duration::from_secs(3), r.lines().next_line()).await {
        Ok(Ok(Some(l))) => l,
        Ok(Ok(None)) => {
            eprintln!("conexión cerrada por la estación");
            std::process::exit(1);
        }
        Ok(Err(e)) => {
            eprintln!("error de IO leyendo respuesta: {}", e);
            std::process::exit(1);
        }
        Err(_) => {
            eprintln!("timeout esperando respuesta de la estación");
            std::process::exit(1);
        }
    };
    match serde_json::from_str(&linea) {
        Ok(resp) => resp,
        Err(e) => {
            eprintln!("error deserializando respuesta: {}", e);
            std::process::exit(1);
        }
    }
}
