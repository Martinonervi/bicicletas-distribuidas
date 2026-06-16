use super::*;
use crate::actor_coordinador::BiciDetectada;

#[actix::test]
async fn devolucion_cross_station() {
    levantar_pagos(18094).await;
    levantar_estacion(config_test(94, 18094, 19094, 19194, vec![peer(95, 19195)])).await;
    let coord_95 =
        levantar_estacion(config_test(95, 18094, 19095, 19195, vec![peer(94, 19194)])).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // usuario 2 libera el slot 1 de est 95 para que esté disponible
    let (mut w2, mut r2) = conectar(19095).await;
    mandar(
        &mut w2,
        &MsgApp::SolicitarAlquiler {
            user_id: 2,
            slot_id: 1,
        },
    )
    .await;
    assert!(
        matches!(recibir(&mut r2).await, RespEstacion::AlquilerOk { .. }),
        "usuario 2 debería poder alquilar en estación 95"
    );

    // usuario 1 alquila en est 94
    let (mut w, mut r) = conectar(19094).await;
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

    // bici de usuario 1 detectada en slot 1 libre de est 95 (cross-station)
    coord_95.do_send(BiciDetectada {
        slot_id: 1,
        bici_id,
    });

    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::DevolucionOk { .. }),
        "esperaba DevolucionOk cross-station, got: {:?}",
        resp
    );
}

#[actix::test]
async fn disponibilidad_actualiza_tras_devolucion_cross_station() {
    levantar_pagos(18110).await;
    levantar_estacion(config_test(
        110,
        18110,
        19112,
        19212,
        vec![peer(111, 19213)],
    ))
    .await;
    let coord_111 = levantar_estacion(config_test(
        111,
        18110,
        19113,
        19213,
        vec![peer(110, 19212)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // usuario 2 libera el slot 1 de est 111
    let (mut w2, mut r2) = conectar(19113).await;
    mandar(
        &mut w2,
        &MsgApp::SolicitarAlquiler {
            user_id: 2,
            slot_id: 1,
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r2).await,
        RespEstacion::AlquilerOk { .. }
    ));

    // usuario 1 alquila en est 110
    let (mut w, mut r) = conectar(19112).await;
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

    coord_111.do_send(BiciDetectada {
        slot_id: 1,
        bici_id,
    });
    assert!(
        matches!(recibir(&mut r).await, RespEstacion::DevolucionOk { .. }),
        "usuario 1 debería recibir DevolucionOk cross-station"
    );

    tokio::time::sleep(Duration::from_millis(500)).await;

    mandar(
        &mut w2,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let estaciones = match recibir(&mut r2).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes, got: {:?}", otro),
    };
    let est111 = estaciones
        .iter()
        .find(|e| e.station_id == 111)
        .expect("debe estar est 111");
    assert!(
        est111.bicis_disponibles.iter().any(|(_, b)| *b == bici_id),
        "bici {} debe estar disponible en est 111 tras cross-station return",
        bici_id
    );
}

#[actix::test]
async fn devolucion_cross_station_sin_lider() {
    // est 150 y 151 arrancan conociendo a est 152 (mayor ID, no corriendo aún)
    // → quedan en elección durante 3s esperando respuesta de 152
    // → en ese window: alquilar en 150, BiciDetectada en 151 (lider_id=None → encola)
    // → arrancar 152 → asume liderazgo → Coordinator llega → procesa la cola
    levantar_pagos(18150).await;
    let coord_150 = levantar_estacion(config_test(
        150,
        18150,
        19150,
        19250,
        vec![peer(151, 19251), peer(152, 19252)],
    ))
    .await;
    let coord_151 = levantar_estacion(config_test(
        151,
        18150,
        19151,
        19251,
        vec![peer(150, 19250), peer(152, 19252)],
    ))
    .await;

    // usuario 2 alquila en 151 para liberar el slot 1
    let (mut w2, mut r2) = conectar(19151).await;
    mandar(
        &mut w2,
        &MsgApp::SolicitarAlquiler {
            user_id: 2,
            slot_id: 1,
        },
    )
    .await;
    assert!(
        matches!(recibir(&mut r2).await, RespEstacion::AlquilerOk { .. }),
        "usuario 2 debe poder alquilar en est 151"
    );

    // usuario 1 alquila en 150
    let (mut w, mut r) = conectar(19150).await;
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
        otro => panic!("esperaba AlquilerOk en est 150, got: {:?}", otro),
    };
    tokio::time::sleep(Duration::from_millis(200)).await;

    // bici detectada en est 151 sin líder → va a devoluciones_pendientes
    coord_151.do_send(BiciDetectada {
        slot_id: 1,
        bici_id,
    });

    // arranca est 152: asume liderazgo, manda Coordinator → 151 procesa la cola
    levantar_estacion(config_test(
        152,
        18150,
        19152,
        19252,
        vec![peer(150, 19250), peer(151, 19251)],
    ))
    .await;

    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::DevolucionOk { .. }),
        "usuario 1 debe recibir DevolucionOk tras cross-station sin líder, got: {:?}",
        resp
    );

    let _ = coord_150;
}

#[actix::test]
async fn bici_detectada_durante_alquiler() {
    levantar_pagos(18172).await;
    let coord_172 = levantar_estacion(config_test(
        172,
        18172,
        19172,
        19272,
        vec![peer(173, 19273)],
    ))
    .await;
    let coord_173 = levantar_estacion(config_test(
        173,
        18172,
        19173,
        19273,
        vec![peer(172, 19272)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // liberar slot 1 de est 173 para que pueda recibir la devolución cross-station
    let (mut w2, mut r2) = conectar(19173).await;
    mandar(
        &mut w2,
        &MsgApp::SolicitarAlquiler {
            user_id: 2,
            slot_id: 1,
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r2).await,
        RespEstacion::AlquilerOk { .. }
    ));

    // usuario 1 alquila en est 172
    let (mut w1, mut r1) = conectar(19172).await;
    mandar(
        &mut w1,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    let bici_id = match recibir(&mut r1).await {
        RespEstacion::AlquilerOk { bici_id, .. } => bici_id,
        otro => panic!("esperaba AlquilerOk, got: {:?}", otro),
    };

    // simultáneamente: usuario 3 alquila slot 2 en est 172
    //                  + bici de usuario 1 detectada en est 173 (devolución cross-station)
    let (mut w3, mut r3) = conectar(19172).await;
    tokio::join!(
        mandar(
            &mut w3,
            &MsgApp::SolicitarAlquiler {
                user_id: 3,
                slot_id: 2
            }
        ),
        async {
            coord_173.do_send(BiciDetectada {
                slot_id: 1,
                bici_id,
            });
        },
    );

    let (resp3, devolucion) = tokio::join!(recibir(&mut r3), recibir(&mut r1));
    assert!(
        matches!(resp3, RespEstacion::AlquilerOk { .. }),
        "usuario 3 debe poder alquilar concurrentemente, got: {:?}",
        resp3
    );
    assert!(
        matches!(devolucion, RespEstacion::DevolucionOk { .. }),
        "usuario 1 debe recibir DevolucionOk cross-station, got: {:?}",
        devolucion
    );

    let _ = coord_172;
}

#[actix::test]
async fn bici_detectada_sin_alquiler_activo() {
    // bici desconocida aparece en slot libre sin alquiler activo → se acepta y queda disponible
    levantar_pagos(18191).await;
    let coord_191 = levantar_estacion(config_test(191, 18191, 19191, 19291, vec![])).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let (mut w, mut r) = conectar(19191).await;

    // liberar slot 1 alquilando la bici que estaba ahí
    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r).await,
        RespEstacion::AlquilerOk { .. }
    ));

    // bici 999 aparece en slot 1 (libre), sin alquiler activo para ella
    coord_191.do_send(BiciDetectada {
        slot_id: 1,
        bici_id: 999,
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    // consultar disponibilidad: bici 999 debe aparecer en slot 1
    mandar(
        &mut w,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let estaciones = match recibir(&mut r).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes, got: {:?}", otro),
    };

    let est191 = estaciones
        .iter()
        .find(|e| e.station_id == 191)
        .expect("debe estar est 191");
    assert!(
        est191.bicis_disponibles.iter().any(|(_, b)| *b == 999),
        "bici 999 debe estar disponible en est 191 tras BiciDetectada sin alquiler activo"
    );
}
