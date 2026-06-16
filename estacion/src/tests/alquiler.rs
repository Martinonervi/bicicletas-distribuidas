use super::*;
use crate::actor_red::SetOffline;

#[actix::test]
async fn alquiler_offline() {
    levantar_pagos(18185).await;
    let _ = std::fs::remove_file("estacion/estado_est_185.json");
    let (_, red) = levantar(config_test(185, 18185, 19185, 19285, vec![])).await;
    esperar_puerto(19185).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    red.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut w, mut r) = conectar(19185).await;
    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::AlquilerOk { .. }),
        "alquiler debe funcionar aunque la estación esté offline, got: {:?}",
        resp
    );
}

#[actix::test]
async fn devolucion_offline() {
    levantar_pagos(18186).await;
    let _ = std::fs::remove_file("estacion/estado_est_186.json");
    let (_, red) = levantar(config_test(186, 18186, 19186, 19286, vec![])).await;
    esperar_puerto(19186).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    // alquilar mientras online para tener un alquiler activo
    let (mut w, mut r) = conectar(19186).await;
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

    red.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_millis(100)).await;

    // devolver mientras offline
    mandar(
        &mut w,
        &MsgApp::DevolverBici {
            user_id: 1,
            bici_id,
            slot_id: 1,
            token_preauth: None,
        },
    )
    .await;
    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::DevolucionOk { .. }),
        "devolución debe funcionar aunque la estación esté offline, got: {:?}",
        resp
    );
}

#[actix::test]
async fn dos_usuarios_bicis_distintas_ambos_ganan() {
    levantar_sistema(170, 18170, 19170, 19270).await;
    let (mut w1, mut r1) = conectar(19170).await;
    let (mut w2, mut r2) = conectar(19170).await;

    tokio::join!(
        mandar(
            &mut w1,
            &MsgApp::SolicitarAlquiler {
                user_id: 1,
                slot_id: 1
            }
        ),
        mandar(
            &mut w2,
            &MsgApp::SolicitarAlquiler {
                user_id: 2,
                slot_id: 2
            }
        ),
    );

    let (resp1, resp2) = tokio::join!(recibir(&mut r1), recibir(&mut r2));
    assert!(
        matches!(resp1, RespEstacion::AlquilerOk { .. }),
        "usuario 1 debe ganar su bici, got: {:?}",
        resp1
    );
    assert!(
        matches!(resp2, RespEstacion::AlquilerOk { .. }),
        "usuario 2 debe ganar su bici, got: {:?}",
        resp2
    );
}

#[actix::test]
async fn alquiler_y_consulta_concurrentes() {
    levantar_sistema(171, 18171, 19171, 19271).await;
    let (mut w1, mut r1) = conectar(19171).await;
    let (mut w2, mut r2) = conectar(19171).await;

    tokio::join!(
        mandar(
            &mut w1,
            &MsgApp::SolicitarAlquiler {
                user_id: 1,
                slot_id: 1
            }
        ),
        mandar(
            &mut w2,
            &MsgApp::ConsultarDisponibilidad {
                ubicacion: (0.0, 0.0)
            }
        ),
    );

    let (resp1, resp2) = tokio::join!(recibir(&mut r1), recibir(&mut r2));
    assert!(
        matches!(resp1, RespEstacion::AlquilerOk { .. }),
        "alquiler debe completarse, got: {:?}",
        resp1
    );
    assert!(
        matches!(resp2, RespEstacion::DisponibilidadRes { .. }),
        "consulta debe completarse, got: {:?}",
        resp2
    );
}

#[actix::test]
async fn dos_devoluciones_simultaneas() {
    levantar_sistema(174, 18174, 19174, 19274).await;
    let (mut w, mut r) = conectar(19174).await;

    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    let bici_id_1 = match recibir(&mut r).await {
        RespEstacion::AlquilerOk { bici_id, .. } => bici_id,
        otro => panic!("esperaba AlquilerOk, got: {:?}", otro),
    };
    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 2,
            slot_id: 2,
        },
    )
    .await;
    let bici_id_2 = match recibir(&mut r).await {
        RespEstacion::AlquilerOk { bici_id, .. } => bici_id,
        otro => panic!("esperaba AlquilerOk, got: {:?}", otro),
    };

    let (mut w1, mut r1) = conectar(19174).await;
    let (mut w2, mut r2) = conectar(19174).await;
    let dev1 = MsgApp::DevolverBici {
        user_id: 1,
        bici_id: bici_id_1,
        slot_id: 1,
        token_preauth: None,
    };
    let dev2 = MsgApp::DevolverBici {
        user_id: 2,
        bici_id: bici_id_2,
        slot_id: 2,
        token_preauth: None,
    };
    tokio::join!(mandar(&mut w1, &dev1), mandar(&mut w2, &dev2));

    let (resp1, resp2) = tokio::join!(recibir(&mut r1), recibir(&mut r2));
    assert!(
        matches!(resp1, RespEstacion::DevolucionOk { .. }),
        "usuario 1 debe poder devolver, got: {:?}",
        resp1
    );
    assert!(
        matches!(resp2, RespEstacion::DevolucionOk { .. }),
        "usuario 2 debe poder devolver, got: {:?}",
        resp2
    );
}

#[actix::test]
async fn dos_devoluciones_mismo_slot_solo_una_gana() {
    levantar_sistema(176, 18176, 19176, 19276).await;
    let (mut w, mut r) = conectar(19176).await;

    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    let bici_id_1 = match recibir(&mut r).await {
        RespEstacion::AlquilerOk { bici_id, .. } => bici_id,
        otro => panic!("esperaba AlquilerOk, got: {:?}", otro),
    };
    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 2,
            slot_id: 2,
        },
    )
    .await;
    let bici_id_2 = match recibir(&mut r).await {
        RespEstacion::AlquilerOk { bici_id, .. } => bici_id,
        otro => panic!("esperaba AlquilerOk, got: {:?}", otro),
    };

    let (mut w1, mut r1) = conectar(19176).await;
    let (mut w2, mut r2) = conectar(19176).await;
    let dev1 = MsgApp::DevolverBici {
        user_id: 1,
        bici_id: bici_id_1,
        slot_id: 1,
        token_preauth: None,
    };
    let dev2 = MsgApp::DevolverBici {
        user_id: 2,
        bici_id: bici_id_2,
        slot_id: 1,
        token_preauth: None,
    };
    tokio::join!(mandar(&mut w1, &dev1), mandar(&mut w2, &dev2));

    let (resp1, resp2) = tokio::join!(recibir(&mut r1), recibir(&mut r2));
    let oks = [&resp1, &resp2]
        .iter()
        .filter(|r| matches!(r, RespEstacion::DevolucionOk { .. }))
        .count();
    let errs = [&resp1, &resp2]
        .iter()
        .filter(|r| matches!(r, RespEstacion::AlquilerError { .. }))
        .count();
    assert_eq!(oks, 1, "exactamente una devolución debe completarse");
    assert_eq!(
        errs, 1,
        "exactamente una devolución debe ser rechazada por slot ocupado"
    );
}

#[actix::test]
async fn tres_alquileres_dos_slots_dos_ganan() {
    levantar_sistema(175, 18175, 19175, 19275).await;
    let (mut w1, mut r1) = conectar(19175).await;
    let (mut w2, mut r2) = conectar(19175).await;
    let (mut w3, mut r3) = conectar(19175).await;

    tokio::join!(
        mandar(
            &mut w1,
            &MsgApp::SolicitarAlquiler {
                user_id: 1,
                slot_id: 1
            }
        ),
        mandar(
            &mut w2,
            &MsgApp::SolicitarAlquiler {
                user_id: 2,
                slot_id: 2
            }
        ),
        mandar(
            &mut w3,
            &MsgApp::SolicitarAlquiler {
                user_id: 3,
                slot_id: 1
            }
        ),
    );

    let (resp1, resp2, resp3) = tokio::join!(recibir(&mut r1), recibir(&mut r2), recibir(&mut r3));
    let oks = [&resp1, &resp2, &resp3]
        .iter()
        .filter(|r| matches!(r, RespEstacion::AlquilerOk { .. }))
        .count();
    let errs = [&resp1, &resp2, &resp3]
        .iter()
        .filter(|r| matches!(r, RespEstacion::AlquilerError { .. }))
        .count();
    assert_eq!(oks, 2, "exactamente 2 usuarios deben ganar");
    assert_eq!(errs, 1, "exactamente 1 usuario debe ser rechazado");
    assert!(
        matches!(resp2, RespEstacion::AlquilerOk { .. }),
        "usuario 2 debe ganar slot 2 sin competencia"
    );
}

#[actix::test]
async fn alquiler_y_devolucion_completo() {
    levantar_sistema(91, 18091, 19091, 19191).await;
    let (mut w, mut r) = conectar(19091).await;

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

    mandar(
        &mut w,
        &MsgApp::DevolverBici {
            user_id: 1,
            bici_id,
            slot_id: 1,
            token_preauth: None,
        },
    )
    .await;
    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::DevolucionOk { .. }),
        "esperaba DevolucionOk, got: {:?}",
        resp
    );
}

#[actix::test]
async fn alquiler_bici_ya_alquilada_es_rechazado() {
    levantar_sistema(92, 18092, 19092, 19192).await;
    let (mut w1, mut r1) = conectar(19092).await;
    let (mut w2, mut r2) = conectar(19092).await;

    mandar(
        &mut w1,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    let resp = recibir(&mut r1).await;
    assert!(
        matches!(resp, RespEstacion::AlquilerOk { .. }),
        "esperaba AlquilerOk, got: {:?}",
        resp
    );

    mandar(
        &mut w2,
        &MsgApp::SolicitarAlquiler {
            user_id: 2,
            slot_id: 1,
        },
    )
    .await;
    let resp = recibir(&mut r2).await;
    assert!(
        matches!(resp, RespEstacion::AlquilerError { .. }),
        "esperaba AlquilerError, got: {:?}",
        resp
    );
}

#[actix::test]
async fn dos_usuarios_misma_bici_solo_uno_gana() {
    levantar_sistema(93, 18093, 19093, 19193).await;
    let (mut w1, mut r1) = conectar(19093).await;
    let (mut w2, mut r2) = conectar(19093).await;

    tokio::join!(
        mandar(
            &mut w1,
            &MsgApp::SolicitarAlquiler {
                user_id: 1,
                slot_id: 1
            }
        ),
        mandar(
            &mut w2,
            &MsgApp::SolicitarAlquiler {
                user_id: 2,
                slot_id: 1
            }
        ),
    );

    let (resp1, resp2) = tokio::join!(recibir(&mut r1), recibir(&mut r2));

    let oks = [&resp1, &resp2]
        .iter()
        .filter(|r| matches!(r, RespEstacion::AlquilerOk { .. }))
        .count();
    let errs = [&resp1, &resp2]
        .iter()
        .filter(|r| matches!(r, RespEstacion::AlquilerError { .. }))
        .count();
    assert_eq!(oks, 1, "exactamente un usuario debe ganar el alquiler");
    assert_eq!(errs, 1, "exactamente un usuario debe ser rechazado");
}

#[actix::test]
async fn devolucion_slot_ocupado() {
    levantar_sistema(97, 18097, 19098, 19198).await;
    let (mut w, mut r) = conectar(19098).await;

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

    // slot 2 tiene bici est_id+10 = 107, está ocupado
    mandar(
        &mut w,
        &MsgApp::DevolverBici {
            user_id: 1,
            bici_id,
            slot_id: 2,
            token_preauth: None,
        },
    )
    .await;
    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::AlquilerError { .. }),
        "debería rechazar devolucion en slot ocupado, got: {:?}",
        resp
    );
}

#[actix::test]
async fn devolucion_bici_sin_alquiler() {
    levantar_sistema(100, 18100, 19102, 19202).await;
    let (mut w, mut r) = conectar(19102).await;

    mandar(
        &mut w,
        &MsgApp::DevolverBici {
            user_id: 1,
            bici_id: 100,
            slot_id: 1,
            token_preauth: None,
        },
    )
    .await;
    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::AlquilerError { .. }),
        "debería rechazar devolucion sin alquiler activo, got: {:?}",
        resp
    );
}

#[actix::test]
async fn alquiler_slot_inexistente() {
    levantar_sistema(101, 18101, 19103, 19203).await;
    let (mut w, mut r) = conectar(19103).await;

    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 999,
        },
    )
    .await;
    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::AlquilerError { .. }),
        "debería rechazar alquiler en slot inexistente, got: {:?}",
        resp
    );
}

#[actix::test]
async fn alquiler_sin_pagos() {
    // no levantamos pagos: pagos_online = false, el 2PC solo espera al slot
    levantar_estacion(config_test(160, 19999, 19160, 19260, vec![])).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let (mut w, mut r) = conectar(19160).await;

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
        otro => panic!("esperaba AlquilerOk sin pagos, got: {:?}", otro),
    };

    mandar(
        &mut w,
        &MsgApp::DevolverBici {
            user_id: 1,
            bici_id,
            slot_id: 1,
            token_preauth: None,
        },
    )
    .await;
    let resp = recibir(&mut r).await;
    assert!(
        matches!(resp, RespEstacion::DevolucionOk { .. }),
        "devolucion debe funcionar aunque pagos esté offline, got: {:?}",
        resp
    );
}

#[actix::test]
async fn disponibilidad_actualiza_tras_alquiler() {
    levantar_sistema(99, 18099, 19101, 19201).await;
    let (mut w, mut r) = conectar(19101).await;

    mandar(
        &mut w,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let antes = match recibir(&mut r).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes, got: {:?}", otro),
    };
    assert_eq!(antes[0].bicis_disponibles.len(), 2);
    assert_eq!(antes[0].slots_libres, 0);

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

    mandar(
        &mut w,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let despues = match recibir(&mut r).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes, got: {:?}", otro),
    };
    assert_eq!(
        despues[0].bicis_disponibles.len(),
        1,
        "una bici menos disponible tras alquiler"
    );
    assert_eq!(despues[0].slots_libres, 1, "un slot libre tras alquiler");
}

#[actix::test]
async fn devolucion_actualiza_disponibilidad() {
    levantar_sistema(106, 18106, 19108, 19208).await;
    let (mut w, mut r) = conectar(19108).await;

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

    mandar(
        &mut w,
        &MsgApp::DevolverBici {
            user_id: 1,
            bici_id,
            slot_id: 1,
            token_preauth: None,
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r).await,
        RespEstacion::DevolucionOk { .. }
    ));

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
    assert_eq!(
        estaciones[0].bicis_disponibles.len(),
        2,
        "la bici debe haber vuelto tras devolución"
    );
    assert_eq!(
        estaciones[0].slots_libres, 0,
        "no debe haber slots libres tras devolución"
    );
}
