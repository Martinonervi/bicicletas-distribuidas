use actix::{Actor, AsyncContext, Context, Handler, Message, MessageResult};
use serde::Serialize;
use std::collections::HashMap;
use std::time::Duration;
use tipos::*;

const TIMEOUT_PREAUTH_SECS: u64 = 30;

/// Respuesta del actor de pagos ante cualquier operación.
#[derive(Serialize, Debug, Clone)]
#[serde(tag = "tipo")]
pub enum PagosResp {
    /// Operación exitosa, incluye el token asociado.
    Ok {
        token: String,
        alquiler_id: AlquilerId,
    },
    /// Operación rechazada con el motivo correspondiente.
    Rechazado {
        motivo: String,
        alquiler_id: AlquilerId,
    },
}

/// Estado de una preautorización dentro del actor de pagos.
enum EstadoAutorizacion {
    /// Hold realizado, todavía no confirmado.
    Pendiente,
    /// Hold confirmado vía commit.
    Confirmada,
}

/// Preautorización registrada para un usuario.
struct Autorizacion {
    user_id: UserId,
    alquiler_id: AlquilerId,
    estado: EstadoAutorizacion,
}

/// Actor que gestiona las preautorizaciones y cobros de los usuarios.
pub struct ActorPagos {
    autorizaciones: HashMap<String, Autorizacion>,
}

impl Default for ActorPagos {
    fn default() -> Self {
        Self::new()
    }
}

impl ActorPagos {
    /// Crea un actor de pagos sin autorizaciones registradas.
    ///
    /// # Retorna
    /// - [`ActorPagos`]: instancia lista para iniciar.
    pub fn new() -> Self {
        Self {
            autorizaciones: HashMap::new(),
        }
    }
}

impl Actor for ActorPagos {
    type Context = Context<Self>;
}

/// Solicita una preautorización (hold) para un usuario.
#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct PreAutorizar {
    pub alquiler_id: AlquilerId,
    pub user_id: UserId,
    pub monto: f64,
}

/// Confirma una preautorización previamente realizada.
#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct Commit {
    pub alquiler_id: AlquilerId,
}

/// Cobra el monto real al usuario, consumiendo el token si existe.
#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct Cobrar {
    pub token: Option<String>,
    pub user_id: UserId,
    pub monto_real: f64,
}

/// Revierte una preautorización liberando el hold.
#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct Revertir {
    pub token: String,
}

//Handlers
impl Handler<PreAutorizar> for ActorPagos {
    type Result = MessageResult<PreAutorizar>;

    fn handle(&mut self, msg: PreAutorizar, ctx: &mut Context<Self>) -> Self::Result {
        let usuario_tiene_alquiler_activo = self
            .autorizaciones
            .values()
            .any(|a| a.user_id == msg.user_id);
        if usuario_tiene_alquiler_activo {
            return MessageResult(PagosResp::Rechazado {
                motivo: "usuario ya tiene un alquiler activo".to_string(),
                alquiler_id: msg.alquiler_id,
            });
        }
        let token = format!("tok_{}", msg.alquiler_id);
        self.autorizaciones.insert(
            token.clone(),
            Autorizacion {
                user_id: msg.user_id,
                alquiler_id: msg.alquiler_id,
                estado: EstadoAutorizacion::Pendiente,
            },
        );
        let token_clone = token.clone();
        ctx.run_later(
            Duration::from_secs(TIMEOUT_PREAUTH_SECS),
            move |act, _ctx| {
                if let Some(auth) = act.autorizaciones.get(&token_clone) {
                    if matches!(auth.estado, EstadoAutorizacion::Pendiente) {
                        act.autorizaciones.remove(&token_clone);
                        println!("PreAuth expirada: {}", token_clone);
                    }
                }
            },
        );
        MessageResult(PagosResp::Ok {
            token,
            alquiler_id: msg.alquiler_id,
        })
    }
}

impl Handler<Commit> for ActorPagos {
    type Result = MessageResult<Commit>;

    fn handle(&mut self, msg: Commit, _ctx: &mut Context<Self>) -> Self::Result {
        let token = format!("tok_{}", msg.alquiler_id);
        if let Some(auth) = self.autorizaciones.get_mut(&token) {
            auth.estado = EstadoAutorizacion::Confirmada;
            MessageResult(PagosResp::Ok {
                token,
                alquiler_id: msg.alquiler_id,
            })
        } else {
            MessageResult(PagosResp::Rechazado {
                motivo: "preautorizacion no encontrada".to_string(),
                alquiler_id: msg.alquiler_id,
            })
        }
    }
}

impl Handler<Cobrar> for ActorPagos {
    type Result = MessageResult<Cobrar>;

    fn handle(&mut self, msg: Cobrar, _ctx: &mut Context<Self>) -> Self::Result {
        let Some(token) = msg.token else {
            println!("Pago offline de User {} con monto: ${:.2}", msg.user_id, msg.monto_real);
            return MessageResult(PagosResp::Ok {
                token: String::new(),
                alquiler_id: 0,
            });
        };
        match self.autorizaciones.get(&token) {
            Some(_) => {
                let auth = self
                    .autorizaciones
                    .remove(&token)
                    .expect("token existia en get");
                MessageResult(PagosResp::Ok {
                    token,
                    alquiler_id: auth.alquiler_id,
                })
            }
            None => MessageResult(PagosResp::Rechazado {
                motivo: "token no encontrado".to_string(),
                alquiler_id: 0,
            }),
        }
    }
}

impl Handler<Revertir> for ActorPagos {
    type Result = MessageResult<Revertir>;

    fn handle(&mut self, msg: Revertir, _ctx: &mut Context<Self>) -> Self::Result {
        let alquiler_id = self
            .autorizaciones
            .remove(&msg.token)
            .map_or(0, |a| a.alquiler_id);
        MessageResult(PagosResp::Ok {
            token: msg.token,
            alquiler_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::Actor;

    fn preautorizar(alquiler_id: AlquilerId) -> PreAutorizar {
        PreAutorizar {
            alquiler_id,
            user_id: 1,
            monto: 100.0,
        }
    }

    #[actix::test]
    async fn preautorizar_duplicada_es_rechazada() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar(1)).await.expect("mailbox error");
        let resp = actor.send(preautorizar(2)).await.expect("mailbox error"); // mismo user_id, distinto alquiler
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn preautorizar_retorna_token() {
        let actor = ActorPagos::new().start();
        let resp = actor.send(preautorizar(1)).await.expect("mailbox error");
        assert!(matches!(resp, PagosResp::Ok { token, .. } if token == "tok_1"));
    }

    #[actix::test]
    async fn commit_con_preautorizacion_valida() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar(2)).await.expect("mailbox error");
        let resp = actor
            .send(Commit { alquiler_id: 2 })
            .await
            .expect("mailbox error");
        assert!(matches!(resp, PagosResp::Ok { .. }));
    }

    #[actix::test]
    async fn commit_sin_preautorizacion_es_rechazado() {
        let actor = ActorPagos::new().start();
        let resp = actor
            .send(Commit { alquiler_id: 999 })
            .await
            .expect("mailbox error");
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn cobrar_consume_el_token() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar(3)).await.expect("mailbox error");
        actor
            .send(Commit { alquiler_id: 3 })
            .await
            .expect("mailbox error");
        let resp = actor
            .send(Cobrar {
                token: Some("tok_3".to_string()),
                user_id: 1,
                monto_real: 80.0,
            })
            .await
            .expect("mailbox error");
        assert!(matches!(resp, PagosResp::Ok { .. }));

        let resp2 = actor
            .send(Cobrar {
                token: Some("tok_3".to_string()),
                user_id: 1,
                monto_real: 80.0,
            })
            .await
            .expect("mailbox error");
        assert!(matches!(resp2, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn cobrar_token_invalido_es_rechazado() {
        let actor = ActorPagos::new().start();
        let resp = actor
            .send(Cobrar {
                token: Some("tok_inexistente".to_string()),
                user_id: 1,
                monto_real: 50.0,
            })
            .await
            .expect("mailbox error");
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn revertir_elimina_la_autorizacion() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar(4)).await.expect("mailbox error");
        actor
            .send(Revertir {
                token: "tok_4".to_string(),
            })
            .await
            .expect("mailbox error");

        let resp = actor
            .send(Commit { alquiler_id: 4 })
            .await
            .expect("mailbox error");
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn flujo_completo_preauth_commit_cobrar() {
        let actor = ActorPagos::new().start();

        let pre = actor.send(preautorizar(5)).await.expect("mailbox error");
        let token = match pre {
            PagosResp::Ok { token, .. } => token,
            PagosResp::Rechazado { motivo, .. } => panic!("preautorizacion rechazada: {}", motivo),
        };

        let commit = actor
            .send(Commit { alquiler_id: 5 })
            .await
            .expect("mailbox error");
        assert!(matches!(commit, PagosResp::Ok { .. }));

        let cobro = actor
            .send(Cobrar {
                token: Some(token),
                user_id: 1,
                monto_real: 75.0,
            })
            .await
            .expect("mailbox error");
        assert!(matches!(cobro, PagosResp::Ok { .. }));
    }
}
