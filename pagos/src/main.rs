mod actor_pagos;

use actix::Actor;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use serde::Deserialize;

use actor_pagos::{ActorPagos, PagosResp, PreAutorizar, Commit, Cobrar, Revertir};

#[derive(Deserialize, Debug)]
#[serde(tag = "tipo")]
enum MensajeTCP {
    PreAutorizar { alquiler_id: String, user_id: String, monto: f64 },
    Commit { alquiler_id: String },
    Cobrar { token: String, monto_real: f64 },
    Revertir { token: String },
}

pub async fn run(addr: &str) {
    let actor = ActorPagos::new().start();
    let listener = TcpListener::bind(addr).await.unwrap();
    println!("Pagos escuchando en {}", addr);

    loop {
        let (socket, peer) = listener.accept().await.unwrap();
        println!("Conexión de {:?}", peer);
        let actor = actor.clone();
        actix::spawn(async move {
            handle_conexion(socket, actor).await;
        });
    }
}

fn main() {
    let system = actix::System::new();
    system.block_on(async {
        run("127.0.0.1:8081").await;
    });
    system.run().unwrap();
}

async fn handle_conexion(socket: tokio::net::TcpStream, actor: actix::Addr<ActorPagos>) {
    let (reader, mut writer) = tokio::io::split(socket);
    let reader = BufReader::new(reader);
    let mut lineas = reader.lines();

    while let Some(linea) = lineas.next_line().await.unwrap() {
        let mensaje: MensajeTCP = match serde_json::from_str(&linea) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("Error deserializando: {}", e);
                continue;
            }
        };

        let respuesta: PagosResp = match mensaje {
            MensajeTCP::PreAutorizar { alquiler_id, user_id, monto } => {
                actor.send(PreAutorizar { alquiler_id, user_id, monto }).await.unwrap()
            }
            MensajeTCP::Commit { alquiler_id } => {
                actor.send(Commit { alquiler_id }).await.unwrap()
            }
            MensajeTCP::Cobrar { token, monto_real } => {
                actor.send(Cobrar { token, monto_real }).await.unwrap()
            }
            MensajeTCP::Revertir { token } => {
                actor.send(Revertir { token }).await.unwrap()
            }
        };

        let json = serde_json::to_string(&respuesta).unwrap();
        writer.write_all(format!("{}\n", json).as_bytes()).await.unwrap();
    }

    println!("Conexión cerrada");
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpStream;
    use tokio::time::{timeout, Duration};

    const PORT_FLUJO_COMPLETO: u16 = 9101;
    const PORT_DOBLE_PREAUTH: u16 = 9102;
    const PORT_COMMIT_HUERFANO: u16 = 9103;
    const PORT_COBRO_DOBLE: u16 = 9104;
    const PORT_REVERTIR: u16 = 9105;

    async fn levantar_servidor(port: u16) {
        let addr = format!("127.0.0.1:{}", port);
        actix::spawn(async move {
            run(&addr).await;
        });
        for _ in 0..20 {
            if TcpStream::connect(format!("127.0.0.1:{}", port)).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("el servidor no levantó a tiempo en el puerto {}", port);
    }

    async fn conectar(port: u16) -> (impl AsyncWriteExt + Unpin, impl AsyncBufReadExt + Unpin) {
        let stream = TcpStream::connect(format!("127.0.0.1:{}", port)).await.unwrap();
        let (r, w) = tokio::io::split(stream);
        (w, BufReader::new(r))
    }

    async fn mandar(writer: &mut (impl AsyncWriteExt + Unpin), json: &str) {
        writer.write_all(format!("{}\n", json).as_bytes()).await.unwrap();
    }

    async fn recibir(lineas: &mut tokio::io::Lines<impl AsyncBufReadExt + Unpin>) -> String {
        timeout(Duration::from_secs(2), lineas.next_line())
            .await
            .expect("timeout esperando response")
            .unwrap()
            .unwrap()
    }

    #[actix::test]
    async fn flujo_completo_por_tcp() {
        levantar_servidor(PORT_FLUJO_COMPLETO).await;
        let (mut w, r) = conectar(PORT_FLUJO_COMPLETO).await;
        let mut lineas = r.lines();

        mandar(&mut w, r#"{"tipo":"PreAutorizar","alquiler_id":"alq_1","user_id":"u1","monto":100.0}"#).await;
        let resp = recibir(&mut lineas).await;
        assert!(resp.contains("\"Ok\""), "esperaba Ok, got: {}", resp);
        assert!(resp.contains("tok_alq_1"));

        mandar(&mut w, r#"{"tipo":"Commit","alquiler_id":"alq_1"}"#).await;
        let resp = recibir(&mut lineas).await;
        assert!(resp.contains("\"Ok\""), "esperaba Ok, got: {}", resp);

        mandar(&mut w, r#"{"tipo":"Cobrar","token":"tok_alq_1","monto_real":80.0}"#).await;
        let resp = recibir(&mut lineas).await;
        assert!(resp.contains("\"Ok\""), "esperaba Ok, got: {}", resp);
    }

    #[actix::test]
    async fn doble_preautorizacion_mismo_usuario_es_rechazada() {
        levantar_servidor(PORT_DOBLE_PREAUTH).await;
        let (mut w, r) = conectar(PORT_DOBLE_PREAUTH).await;
        let mut lineas = r.lines();

        mandar(&mut w, r#"{"tipo":"PreAutorizar","alquiler_id":"alq_1","user_id":"u1","monto":100.0}"#).await;
        recibir(&mut lineas).await;

        mandar(&mut w, r#"{"tipo":"PreAutorizar","alquiler_id":"alq_2","user_id":"u1","monto":100.0}"#).await;
        let resp = recibir(&mut lineas).await;
        assert!(resp.contains("\"Rechazado\""), "esperaba Rechazado, got: {}", resp);
    }

    #[actix::test]
    async fn commit_sin_preautorizacion_es_rechazado() {
        levantar_servidor(PORT_COMMIT_HUERFANO).await;
        let (mut w, r) = conectar(PORT_COMMIT_HUERFANO).await;
        let mut lineas = r.lines();

        mandar(&mut w, r#"{"tipo":"Commit","alquiler_id":"inexistente"}"#).await;
        let resp = recibir(&mut lineas).await;
        assert!(resp.contains("\"Rechazado\""), "esperaba Rechazado, got: {}", resp);
    }

    #[actix::test]
    async fn cobrar_dos_veces_el_mismo_token() {
        levantar_servidor(PORT_COBRO_DOBLE).await;
        let (mut w, r) = conectar(PORT_COBRO_DOBLE).await;
        let mut lineas = r.lines();

        mandar(&mut w, r#"{"tipo":"PreAutorizar","alquiler_id":"alq_1","user_id":"u1","monto":100.0}"#).await;
        recibir(&mut lineas).await;

        mandar(&mut w, r#"{"tipo":"Cobrar","token":"tok_alq_1","monto_real":80.0}"#).await;
        let resp1 = recibir(&mut lineas).await;
        assert!(resp1.contains("\"Ok\""), "esperaba Ok, got: {}", resp1);

        mandar(&mut w, r#"{"tipo":"Cobrar","token":"tok_alq_1","monto_real":80.0}"#).await;
        let resp2 = recibir(&mut lineas).await;
        assert!(resp2.contains("\"Rechazado\""), "esperaba Rechazado, got: {}", resp2);
    }

    #[actix::test]
    async fn revertir_impide_cobro_posterior() {
        levantar_servidor(PORT_REVERTIR).await;
        let (mut w, r) = conectar(PORT_REVERTIR).await;
        let mut lineas = r.lines();

        mandar(&mut w, r#"{"tipo":"PreAutorizar","alquiler_id":"alq_1","user_id":"u1","monto":100.0}"#).await;
        recibir(&mut lineas).await;

        mandar(&mut w, r#"{"tipo":"Revertir","token":"tok_alq_1"}"#).await;
        recibir(&mut lineas).await;

        mandar(&mut w, r#"{"tipo":"Cobrar","token":"tok_alq_1","monto_real":80.0}"#).await;
        let resp = recibir(&mut lineas).await;
        assert!(resp.contains("\"Rechazado\""), "esperaba Rechazado, got: {}", resp);
    }
}
