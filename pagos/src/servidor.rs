use crate::actor_pagos::{ActorPagos, Cobrar, Commit, PreAutorizar, Revertir};
use actix::Actor;
use logger::Logger;
use serde::Deserialize;
use std::sync::Arc;
use tipos::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// Mensajes del protocolo de pagos recibidos por TCP desde la estación.
#[derive(Deserialize, Debug)]
#[serde(tag = "tipo")]
enum MensajeTCP {
    /// Solicita una preautorización.
    PreAutorizar {
        alquiler_id: AlquilerId,
        user_id: UserId,
        monto: f64,
    },
    /// Confirma una preautorización.
    Commit { alquiler_id: AlquilerId },
    /// Cobra el monto real al usuario.
    Cobrar {
        token: Option<String>,
        user_id: UserId,
        monto_real: f64,
    },
    /// Revierte una preautorización.
    Revertir { token: String },
}

/// Levanta el servidor de pagos y atiende conexiones TCP entrantes.
///
/// Por cada conexión spawnea una tarea que procesa los mensajes del protocolo.
///
/// # Argumentos
/// - `addr`: dirección `host:puerto` donde escuchar (ej. `"127.0.0.1:8081"`).
/// - 'log_global': logger global en pagos.
pub async fn run(addr: &str, log_global: Arc<Logger>) {
    let actor = ActorPagos::new().start();
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            log_global.error(&format!("Error al escuchar en {}: {}", addr, e));
            return;
        }
    };
    log_global.info(&format!("Pagos escuchando en {}", addr));

    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                log_global.error(&format!("Error aceptando conexión: {}", e));
                continue;
            }
        };
        log_global.info(&format!("Conexión de {:?}", peer));
        let actor = actor.clone();
        let log_global_clone = log_global.clone();
        actix::spawn(async move {
            handle_conexion(socket, actor, log_global_clone).await;
        });
    }
}

/// Procesa los mensajes de una conexión TCP, reenviándolos al actor de pagos.
///
/// # Argumentos
/// - `socket`: conexión TCP con la estación.
/// - `actor`: dirección del actor de pagos que procesa cada mensaje.
/// - 'log_global': logger global en pagos.
async fn handle_conexion(
    socket: tokio::net::TcpStream,
    actor: actix::Addr<ActorPagos>,
    log_global: Arc<Logger>,
) {
    let (reader, mut writer) = tokio::io::split(socket);
    let mut lineas = BufReader::new(reader).lines();

    while let Ok(Some(linea)) = lineas.next_line().await {
        let mensaje: MensajeTCP = match serde_json::from_str(&linea) {
            Ok(m) => m,
            Err(e) => {
                log_global.error(&format!("Error deserializando: {}", e));
                continue;
            }
        };

        match mensaje {
            MensajeTCP::PreAutorizar {
                alquiler_id,
                user_id,
                monto,
            } => {
                let Ok(respuesta) = actor
                    .send(PreAutorizar {
                        alquiler_id,
                        user_id,
                        monto,
                    })
                    .await
                else {
                    break;
                };
                let Ok(json) = serde_json::to_string(&respuesta) else {
                    continue;
                };
                if writer
                    .write_all(format!("{}\n", json).as_bytes())
                    .await
                    .is_err()
                {
                    break;
                }
            }
            MensajeTCP::Commit { alquiler_id } => {
                if actor.send(Commit { alquiler_id }).await.is_err() {
                    break;
                }
            }
            MensajeTCP::Cobrar {
                token,
                user_id,
                monto_real,
            } => {
                if actor
                    .send(Cobrar {
                        token,
                        user_id,
                        monto_real,
                    })
                    .await
                    .is_err()
                {
                    log_global.error("Error enviando Cobrar al actor de pagos");
                    break;
                }
                println!("Cobro ${:.2}", monto_real);
            }
            MensajeTCP::Revertir { token } => {
                if actor.send(Revertir { token }).await.is_err() {
                    break;
                }
            }
        };
    }
    log_global.warning("Conexión cerrada");
}
