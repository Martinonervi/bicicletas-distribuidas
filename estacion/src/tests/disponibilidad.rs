use super::*;
use crate::actor_red::SetOffline;

#[actix::test]
async fn consultar_disponibilidad_offline_sin_cache() {
    // nunca hubo una consulta previa → caché vacío → responde solo con datos propios
    levantar_pagos(18180).await;
    let cfg = config_test(180, 18180, 19180, 19280, vec![]);
    let _ = std::fs::remove_file("estacion/estado_est_180.json");
    let (_, red) = levantar(cfg).await;
    esperar_puerto(19180).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    red.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut w, mut r) = conectar(19180).await;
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
        estaciones.len(),
        1,
        "debe responder solo con su propia estación"
    );
    assert_eq!(estaciones[0].station_id, 180);
    assert_eq!(estaciones[0].bicis_disponibles.len(), 2);
}

#[actix::test]
async fn consultar_disponibilidad_offline_con_cache() {
    // est 181 (no-líder) consulta primero → popula caché → se va offline → vuelve a consultar
    levantar_pagos(18181).await;
    let _ = std::fs::remove_file("estacion/estado_est_181.json");
    let (_, red_181) = levantar(config_test(
        181,
        18181,
        19181,
        19281,
        vec![peer(182, 19282)],
    ))
    .await;
    esperar_puerto(19181).await;
    levantar_estacion(config_test(
        182,
        18181,
        19182,
        19282,
        vec![peer(181, 19281)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // primera consulta a est 181 (no-líder): popula su caché
    let (mut w, mut r) = conectar(19181).await;
    mandar(
        &mut w,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r).await,
        RespEstacion::DisponibilidadRes { .. }
    ));

    red_181.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_millis(100)).await;

    // segunda consulta mientras offline: debe usar el caché
    let (mut w2, mut r2) = conectar(19181).await;
    mandar(
        &mut w2,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let estaciones = match recibir(&mut r2).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes offline, got: {:?}", otro),
    };

    assert_eq!(
        estaciones.len(),
        2,
        "debe devolver ambas estaciones del caché"
    );
    let ids: Vec<u32> = estaciones.iter().map(|e| e.station_id).collect();
    assert!(ids.contains(&181), "debe estar est 181");
    assert!(ids.contains(&182), "debe estar est 182");
}

#[actix::test]
async fn consultar_disponibilidad_offline_datos_propios_actualizados() {
    // est 183 popula caché, se va offline, alquila una bici, consulta → su propia info debe estar fresca
    levantar_pagos(18183).await;
    let _ = std::fs::remove_file("estacion/estado_est_183.json");
    let (_, red_183) = levantar(config_test(
        183,
        18183,
        19183,
        19283,
        vec![peer(184, 19284)],
    ))
    .await;
    esperar_puerto(19183).await;
    levantar_estacion(config_test(
        184,
        18183,
        19184,
        19284,
        vec![peer(183, 19283)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // popular caché de est 183
    let (mut w, mut r) = conectar(19183).await;
    mandar(
        &mut w,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r).await,
        RespEstacion::DisponibilidadRes { .. }
    ));

    // ir offline y alquilar una bici (operación local, funciona sin pagos)
    red_183.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_millis(100)).await;

    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    assert!(
        matches!(recibir(&mut r).await, RespEstacion::AlquilerOk { .. }),
        "alquiler debe funcionar aunque offline"
    );

    // consultar disponibilidad offline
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

    let est183 = estaciones
        .iter()
        .find(|e| e.station_id == 183)
        .expect("debe estar est 183");
    assert_eq!(
        est183.bicis_disponibles.len(),
        1,
        "debe mostrar 1 bici menos: el alquiler offline debe verse reflejado"
    );
    assert_eq!(
        est183.slots_libres, 1,
        "debe mostrar el slot libre tras el alquiler"
    );
}

#[actix::test]
async fn ciclo_completo_disponibilidad() {
    levantar_sistema(115, 18115, 19116, 19216).await;
    let (mut w, mut r) = conectar(19116).await;

    // antes del alquiler: 2 bicis, 0 slots libres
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

    // alquilar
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

    // durante el alquiler: 1 bici, 1 slot libre
    mandar(
        &mut w,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let durante = match recibir(&mut r).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes, got: {:?}", otro),
    };
    assert_eq!(durante[0].bicis_disponibles.len(), 1);
    assert_eq!(durante[0].slots_libres, 1);

    // devolver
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

    // después de devolver: vuelve a 2 bicis, 0 slots libres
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
    assert_eq!(despues[0].bicis_disponibles.len(), 2);
    assert_eq!(despues[0].slots_libres, 0);
}

#[actix::test]
async fn consultar_disponibilidad() {
    levantar_sistema(98, 18098, 19100, 19200).await;
    let (mut w, mut r) = conectar(19100).await;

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

    assert_eq!(estaciones.len(), 1, "debe haber una estación");
    let est = &estaciones[0];
    assert_eq!(est.station_id, 98);
    assert_eq!(
        est.bicis_disponibles.len(),
        2,
        "deben haber 2 bicis disponibles"
    );
    assert_eq!(est.slots_libres, 0, "no debe haber slots libres");
}

#[actix::test]
async fn consultar_disponibilidad_multi_estacion() {
    levantar_pagos(18102).await;
    levantar_estacion(config_test(
        102,
        18102,
        19104,
        19204,
        vec![peer(103, 19205)],
    ))
    .await;
    levantar_estacion(config_test(
        103,
        18102,
        19105,
        19205,
        vec![peer(102, 19204)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // consultar desde la no-líder (102): reenvía al líder (103) y devuelve todo
    let (mut w, mut r) = conectar(19104).await;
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

    assert_eq!(estaciones.len(), 2, "debe haber 2 estaciones");
    let ids: Vec<u32> = estaciones.iter().map(|e| e.station_id).collect();
    assert!(ids.contains(&102), "debe estar estación 102");
    assert!(ids.contains(&103), "debe estar estación 103");
}

#[actix::test]
async fn alquiler_en_no_lider() {
    levantar_pagos(18104).await;
    levantar_estacion(config_test(
        104,
        18104,
        19106,
        19206,
        vec![peer(105, 19207)],
    ))
    .await;
    levantar_estacion(config_test(
        105,
        18104,
        19107,
        19207,
        vec![peer(104, 19206)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // alquilar en la no-líder (104): el alquiler es local
    let (mut w, mut r) = conectar(19106).await;
    mandar(
        &mut w,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    assert!(
        matches!(recibir(&mut r).await, RespEstacion::AlquilerOk { .. }),
        "alquiler en no-líder debería funcionar"
    );

    tokio::time::sleep(Duration::from_millis(500)).await;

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

    let est104 = estaciones
        .iter()
        .find(|e| e.station_id == 104)
        .expect("debe estar estación 104");
    assert_eq!(
        est104.bicis_disponibles.len(),
        1,
        "bici 104 debería estar alquilada"
    );
    assert_eq!(est104.slots_libres, 1, "slot 1 debería estar libre");
}

#[actix::test]
async fn disponibilidad_desde_lider_con_estacion_offline() {
    // est 187 (no-líder) se va offline y alquila → el líder (188) no se entera: sigue mostrando 2 bicis
    levantar_pagos(18187).await;
    let _ = std::fs::remove_file("estacion/estado_est_187.json");
    let (_, red_187) = levantar(config_test(
        187,
        18187,
        19187,
        19287,
        vec![peer(188, 19288)],
    ))
    .await;
    esperar_puerto(19187).await;
    levantar_estacion(config_test(
        188,
        18187,
        19188,
        19288,
        vec![peer(187, 19287)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // est 187 se va offline y alquila una bici (no puede avisar al líder)
    red_187.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut w187, mut r187) = conectar(19187).await;
    mandar(
        &mut w187,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r187).await,
        RespEstacion::AlquilerOk { .. }
    ));

    // consultar desde el líder (188): debe mostrar est 187 con 2 bicis (dato stale)
    let (mut w188, mut r188) = conectar(19188).await;
    mandar(
        &mut w188,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let estaciones = match recibir(&mut r188).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes, got: {:?}", otro),
    };

    let est187 = estaciones
        .iter()
        .find(|e| e.station_id == 187)
        .expect("est 187 debe aparecer");
    assert_eq!(
        est187.bicis_disponibles.len(),
        2,
        "el líder no sabe del alquiler offline: debe mostrar 2 bicis (stale)"
    );
}

#[actix::test]
async fn sincroniza_estado_al_volver_online() {
    // est 189 se va offline, alquila una bici, vuelve online → el líder (190) eventualmente ve el cambio
    levantar_pagos(18189).await;
    let _ = std::fs::remove_file("estacion/estado_est_189.json");
    let (_, red_189) = levantar(config_test(
        189,
        18189,
        19189,
        19289,
        vec![peer(190, 19290)],
    ))
    .await;
    esperar_puerto(19189).await;
    levantar_estacion(config_test(
        190,
        18189,
        19190,
        19290,
        vec![peer(189, 19289)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // offline + alquiler local
    red_189.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut w189, mut r189) = conectar(19189).await;
    mandar(
        &mut w189,
        &MsgApp::SolicitarAlquiler {
            user_id: 1,
            slot_id: 1,
        },
    )
    .await;
    assert!(matches!(
        recibir(&mut r189).await,
        RespEstacion::AlquilerOk { .. }
    ));

    // volver online: re-elección + actualizar_estado al líder
    red_189.do_send(SetOffline(false));
    tokio::time::sleep(Duration::from_secs(5)).await;

    // consultar desde el líder (190): ahora debe ver que est 189 tiene 1 bici
    let (mut w190, mut r190) = conectar(19190).await;
    mandar(
        &mut w190,
        &MsgApp::ConsultarDisponibilidad {
            ubicacion: (0.0, 0.0),
        },
    )
    .await;
    let estaciones = match recibir(&mut r190).await {
        RespEstacion::DisponibilidadRes { estaciones } => estaciones,
        otro => panic!("esperaba DisponibilidadRes, got: {:?}", otro),
    };

    let est189 = estaciones
        .iter()
        .find(|e| e.station_id == 189)
        .expect("est 189 debe aparecer");
    assert_eq!(
        est189.bicis_disponibles.len(),
        1,
        "tras volver online, el líder debe ver el alquiler que ocurrió offline"
    );
}
