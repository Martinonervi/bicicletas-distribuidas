use super::*;

#[actix::test]
async fn persistencia_tras_reinicio() {
    levantar_pagos(18096).await;
    levantar_estacion(config_test(96, 18096, 19096, 19196, vec![])).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let (mut w, mut r) = conectar(19096).await;
    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    let bici_id = match recibir(&mut r).await {
        RespEstacion::AlquilerOk { bici_id, .. } => bici_id,
        otro => panic!("esperaba AlquilerOk, got: {:?}", otro),
    };
    tokio::time::sleep(Duration::from_millis(300)).await;

    // "reiniciar": nueva instancia, mismo est_id, sin borrar el archivo de estado, puertos distintos
    let cfg2 = config_test(96, 18096, 19097, 19197, vec![]);
    levantar(cfg2).await;
    esperar_puerto(19097).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    // el alquiler fue restaurado: la devolución debe funcionar
    let (mut w2, mut r2) = conectar(19097).await;
    mandar(
        &mut w2,
        &MsgApp::DevolverBici {
            user_id: 1,
            bici_id,
            slot_id: 1,
            token_preauth: None,
        },
    )
    .await;
    let resp = recibir(&mut r2).await;
    assert!(
        matches!(resp, RespEstacion::DevolucionOk { .. }),
        "debería poder devolver la bici tras reinicio, got: {:?}",
        resp
    );

    let _ = std::fs::remove_file("estacion/estado_est_96.json");
}
