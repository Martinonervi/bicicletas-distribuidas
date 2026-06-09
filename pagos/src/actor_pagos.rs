use actix::{Actor, Context, Handler, Message, MessageResult};
use std::collections::HashMap;
use serde::Serialize;

#[derive(Serialize, Debug, Clone)]
#[serde(tag = "tipo")]
pub enum PagosResp {
    Ok { token: String },
    Rechazado { motivo: String },
}

struct Autorizacion {
    user_id: String,
    monto_preauth: f64,
}

pub struct ActorPagos {
    autorizaciones: HashMap<String, Autorizacion>,
}

impl ActorPagos {
    pub fn new() -> Self {
        Self { autorizaciones: HashMap::new() }
    }
}

impl Actor for ActorPagos {
    type Context = Context<Self>;
}

// Mensajes

#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct PreAutorizar {
    pub alquiler_id: String,
    pub user_id: String,
    pub monto: f64,
}

#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct Commit {
    pub alquiler_id: String,
}

#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct Cobrar {
    pub token: String,
    pub monto_real: f64,
}

#[derive(Message)]
#[rtype(result = "PagosResp")]
pub struct Revertir {
    pub token: String,
}

//Handlers
impl Handler<PreAutorizar> for ActorPagos {
    type Result = MessageResult<PreAutorizar>;

    fn handle(&mut self, msg: PreAutorizar, _ctx: &mut Context<Self>) -> Self::Result {
        let usuario_tiene_alquiler_activo = self.autorizaciones.values().any(|a| a.user_id == msg.user_id);
        if usuario_tiene_alquiler_activo {
            return MessageResult(PagosResp::Rechazado { motivo: "usuario ya tiene un alquiler activo".to_string() });
        }
        let token = format!("tok_{}", msg.alquiler_id);
        self.autorizaciones.insert(token.clone(), Autorizacion {
            user_id: msg.user_id,
            monto_preauth: msg.monto,
        });
        MessageResult(PagosResp::Ok { token })
    }
}

impl Handler<Commit> for ActorPagos {
    type Result = MessageResult<Commit>;

    fn handle(&mut self, msg: Commit, _ctx: &mut Context<Self>) -> Self::Result {
        let token = format!("tok_{}", msg.alquiler_id);
        if self.autorizaciones.contains_key(&token) {
            MessageResult(PagosResp::Ok { token })
        } else {
            MessageResult(PagosResp::Rechazado { motivo: "preautorizacion no encontrada".to_string() })
        }
    }
}

impl Handler<Cobrar> for ActorPagos {
    type Result = MessageResult<Cobrar>;

    fn handle(&mut self, msg: Cobrar, _ctx: &mut Context<Self>) -> Self::Result {
        if self.autorizaciones.remove(&msg.token).is_some() {
            MessageResult(PagosResp::Ok { token: msg.token })
        } else {
            MessageResult(PagosResp::Rechazado { motivo: "token no encontrado".to_string() })
        }
    }
}

impl Handler<Revertir> for ActorPagos {
    type Result = MessageResult<Revertir>;

    fn handle(&mut self, msg: Revertir, _ctx: &mut Context<Self>) -> Self::Result {
        self.autorizaciones.remove(&msg.token);
        MessageResult(PagosResp::Ok { token: msg.token })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix::Actor;

    fn preautorizar(alquiler_id: &str) -> PreAutorizar {
        PreAutorizar {
            alquiler_id: alquiler_id.to_string(),
            user_id: "user_1".to_string(),
            monto: 100.0,
        }
    }

    #[actix::test]
    async fn preautorizar_duplicada_es_rechazada() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar("alq_1")).await.unwrap();
        let resp = actor.send(preautorizar("alq_2")).await.unwrap(); // mismo user_id, distinto alquiler
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test] //para hacer .await en el test
    async fn preautorizar_retorna_token() {
        let actor = ActorPagos::new().start();
        let resp = actor.send(preautorizar("alq_1")).await.unwrap();
        assert!(matches!(resp, PagosResp::Ok { token } if token == "tok_alq_1"));
    }

    #[actix::test]
    async fn commit_con_preautorizacion_valida() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar("alq_2")).await.unwrap();
        let resp = actor.send(Commit { alquiler_id: "alq_2".to_string() }).await.unwrap();
        assert!(matches!(resp, PagosResp::Ok { .. })); //no le importa lo de adentro
    }

    #[actix::test]
    async fn commit_sin_preautorizacion_es_rechazado() {
        let actor = ActorPagos::new().start();
        let resp = actor.send(Commit { alquiler_id: "inexistente".to_string() }).await.unwrap();
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn cobrar_consume_el_token() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar("alq_3")).await.unwrap();
        let resp = actor.send(Cobrar { token: "tok_alq_3".to_string(), monto_real: 80.0 }).await.unwrap();
        assert!(matches!(resp, PagosResp::Ok { .. }));

        let resp2 = actor.send(Cobrar { token: "tok_alq_3".to_string(), monto_real: 80.0 }).await.unwrap();
        assert!(matches!(resp2, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn cobrar_token_invalido_es_rechazado() {
        let actor = ActorPagos::new().start();
        let resp = actor.send(Cobrar { token: "tok_inexistente".to_string(), monto_real: 50.0 }).await.unwrap();
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn revertir_elimina_la_autorizacion() {
        let actor = ActorPagos::new().start();
        actor.send(preautorizar("alq_4")).await.unwrap();
        actor.send(Revertir { token: "tok_alq_4".to_string() }).await.unwrap();

        let resp = actor.send(Commit { alquiler_id: "alq_4".to_string() }).await.unwrap();
        assert!(matches!(resp, PagosResp::Rechazado { .. }));
    }

    #[actix::test]
    async fn flujo_completo_preauth_commit_cobrar() {
        let actor = ActorPagos::new().start();

        let pre = actor.send(preautorizar("alq_5")).await.unwrap();
        let token = match pre {
            PagosResp::Ok { token } => token,
            PagosResp::Rechazado { motivo } => panic!("preautorizacion rechazada: {}", motivo),
        };

        let commit = actor.send(Commit { alquiler_id: "alq_5".to_string() }).await.unwrap();
        assert!(matches!(commit, PagosResp::Ok { .. }));

        let cobro = actor.send(Cobrar { token, monto_real: 75.0 }).await.unwrap();
        assert!(matches!(cobro, PagosResp::Ok { .. }));
    }
}
