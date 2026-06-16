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

#[cfg(test)]
mod tests {
    use super::run;
    use logger::Logger;
    use std::sync::Arc;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpStream;
    use tokio::time::{timeout, Duration};

    const PORT_FLUJO_COMPLETO: u16 = 9101;
    const PORT_DOBLE_PREAUTH: u16 = 9102;
    const PORT_COMMIT_HUERFANO: u16 = 9103;
    const PORT_COBRO_DOBLE: u16 = 9104;
    const PORT_REVERTIR: u16 = 9105;

    async fn levantar_servidor(port: u16) {
        Logger::clear_session_logs(&["pagos.log"]);
        let log_global = Arc::new(Logger::new("pagos.log", false));
        let addr = format!("127.0.0.1:{}", port);

        actix::spawn(async move {
            run(&addr, log_global).await;
        });
        for _ in 0..20 {
            if TcpStream::connect(format!("127.0.0.1:{}", port))
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("el servidor no levantó a tiempo en el puerto {}", port);
    }

    async fn conectar(port: u16) -> (impl AsyncWriteExt + Unpin, impl AsyncBufReadExt + Unpin) {
        let stream = TcpStream::connect(format!("127.0.0.1:{}", port))
            .await
            .expect("fallo al conectar");
        let (r, w) = tokio::io::split(stream);
        (w, BufReader::new(r))
    }

    async fn mandar(writer: &mut (impl AsyncWriteExt + Unpin), json: &str) {
        writer
            .write_all(format!("{}\n", json).as_bytes())
            .await
            .expect("fallo al escribir");
    }

    async fn recibir(reader: &mut (impl AsyncBufReadExt + Unpin)) -> String {
        timeout(Duration::from_secs(2), reader.lines().next_line())
            .await
            .expect("timeout")
            .expect("error de IO")
            .expect("conexión cerrada")
    }

    #[actix::test]
    async fn flujo_completo_por_tcp() {
        levantar_servidor(PORT_FLUJO_COMPLETO).await;
        let (mut w, mut r) = conectar(PORT_FLUJO_COMPLETO).await;
        mandar(
            &mut w,
            r#"{"tipo":"PreAutorizar","alquiler_id":1,"user_id":1,"monto":100.0}"#,
        )
        .await;
        let resp = recibir(&mut r).await;
        assert!(resp.contains("\"Ok\""), "esperaba Ok, got: {}", resp);
        assert!(resp.contains("tok_1"));
        mandar(&mut w, r#"{"tipo":"Commit","alquiler_id":1}"#).await;
        mandar(
            &mut w,
            r#"{"tipo":"Cobrar","token":"tok_1","user_id":1,"monto_real":80.0}"#,
        )
        .await;
    }

    #[actix::test]
    async fn doble_preautorizacion_mismo_usuario_es_rechazada() {
        levantar_servidor(PORT_DOBLE_PREAUTH).await;
        let (mut w, mut r) = conectar(PORT_DOBLE_PREAUTH).await;
        mandar(
            &mut w,
            r#"{"tipo":"PreAutorizar","alquiler_id":1,"user_id":1,"monto":100.0}"#,
        )
        .await;
        recibir(&mut r).await;
        mandar(
            &mut w,
            r#"{"tipo":"PreAutorizar","alquiler_id":2,"user_id":1,"monto":100.0}"#,
        )
        .await;
        let resp = recibir(&mut r).await;
        assert!(
            resp.contains("\"Rechazado\""),
            "esperaba Rechazado, got: {}",
            resp
        );
    }

    #[actix::test]
    async fn commit_sin_preautorizacion_es_rechazado() {
        levantar_servidor(PORT_COMMIT_HUERFANO).await;
        let (mut w, _r) = conectar(PORT_COMMIT_HUERFANO).await;
        mandar(&mut w, r#"{"tipo":"Commit","alquiler_id":999}"#).await;
    }

    #[actix::test]
    async fn cobrar_dos_veces_el_mismo_token() {
        levantar_servidor(PORT_COBRO_DOBLE).await;
        let (mut w, mut r) = conectar(PORT_COBRO_DOBLE).await;
        mandar(
            &mut w,
            r#"{"tipo":"PreAutorizar","alquiler_id":1,"user_id":1,"monto":100.0}"#,
        )
        .await;
        recibir(&mut r).await;
        mandar(
            &mut w,
            r#"{"tipo":"Cobrar","token":"tok_1","user_id":1,"monto_real":80.0}"#,
        )
        .await;
        mandar(
            &mut w,
            r#"{"tipo":"Cobrar","token":"tok_1","user_id":1,"monto_real":80.0}"#,
        )
        .await;
    }

    #[actix::test]
    async fn revertir_impide_cobro_posterior() {
        levantar_servidor(PORT_REVERTIR).await;
        let (mut w, mut r) = conectar(PORT_REVERTIR).await;
        mandar(
            &mut w,
            r#"{"tipo":"PreAutorizar","alquiler_id":1,"user_id":1,"monto":100.0}"#,
        )
        .await;
        recibir(&mut r).await;
        mandar(&mut w, r#"{"tipo":"Revertir","token":"tok_1"}"#).await;
        mandar(
            &mut w,
            r#"{"tipo":"Cobrar","token":"tok_1","user_id":1,"monto_real":80.0}"#,
        )
        .await;
    }
}
