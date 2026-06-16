use super::*;
use crate::actor_red::SetOffline;

#[actix::test]
async fn eleccion_gana_mayor_id() {
    levantar_pagos(18107).await;
    levantar_estacion(config_test(
        107,
        18107,
        19109,
        19209,
        vec![peer(108, 19210), peer(109, 19211)],
    ))
    .await;
    levantar_estacion(config_test(
        108,
        18107,
        19110,
        19210,
        vec![peer(107, 19209), peer(109, 19211)],
    ))
    .await;
    levantar_estacion(config_test(
        109,
        18107,
        19111,
        19211,
        vec![peer(107, 19209), peer(108, 19210)],
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // est 109 (mayor ID) debe ser líder
    let (lider, id) = consultar_rol(19111).await;
    assert!(lider, "est 109 debe ser líder");
    assert_eq!(id, Some(109));

    let (lider107, id107) = consultar_rol(19109).await;
    assert!(!lider107, "est 107 no debe ser líder");
    assert_eq!(id107, Some(109), "est 107 debe conocer a 109 como líder");

    let (lider108, id108) = consultar_rol(19110).await;
    assert!(!lider108, "est 108 no debe ser líder");
    assert_eq!(id108, Some(109), "est 108 debe conocer a 109 como líder");
}

#[actix::test]
async fn reeleccion_cuando_lider_cae() {
    levantar_pagos(18108).await;
    levantar_estacion(config_test(
        112,
        18108,
        19114,
        19214,
        vec![peer(113, 19215)],
    ))
    .await;
    let red_113 = {
        let cfg = config_test(113, 18108, 19115, 19215, vec![peer(112, 19214)]);
        let (_, red) = levantar(cfg).await;
        esperar_puerto(19115).await;
        red
    };
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let (es_lider, _) = consultar_rol(19115).await;
    assert!(es_lider, "est 113 debe ser líder inicial");

    red_113.do_send(SetOffline(true));

    // heartbeat timeout (5s) + poll interval (2s) + election timeout (3s) + margen
    tokio::time::sleep(Duration::from_secs(12)).await;

    let (nuevo_lider, id) = consultar_rol(19114).await;
    assert!(
        nuevo_lider,
        "est 112 debe ser nuevo líder tras caída de est 113"
    );
    assert_eq!(id, Some(112));
}

#[actix::test]
async fn reeleccion_gana_segundo_mayor() {
    levantar_pagos(18120).await;
    levantar_estacion(config_test(
        120,
        18120,
        19120,
        19220,
        vec![peer(121, 19221), peer(122, 19222)],
    ))
    .await;
    levantar_estacion(config_test(
        121,
        18120,
        19121,
        19221,
        vec![peer(120, 19220), peer(122, 19222)],
    ))
    .await;
    let red_122 = {
        let cfg = config_test(
            122,
            18120,
            19122,
            19222,
            vec![peer(120, 19220), peer(121, 19221)],
        );
        let (_, red) = levantar(cfg).await;
        esperar_puerto(19122).await;
        red
    };
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let (es_lider, _) = consultar_rol(19122).await;
    assert!(es_lider, "est 122 debe ser líder inicial");

    red_122.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_secs(12)).await;

    // est 121 (segundo mayor) debe ganar
    let (lider121, id121) = consultar_rol(19121).await;
    assert!(lider121, "est 121 debe ser nuevo líder");
    assert_eq!(id121, Some(121));

    let (lider120, id120) = consultar_rol(19120).await;
    assert!(!lider120, "est 120 no debe ser líder");
    assert_eq!(id120, Some(121), "est 120 debe conocer a 121 como líder");
}

#[actix::test]
async fn lider_vuelve_retoma_liderazgo() {
    levantar_pagos(18130).await;
    levantar_estacion(config_test(
        130,
        18130,
        19130,
        19230,
        vec![peer(131, 19231)],
    ))
    .await;
    let red_131 = {
        let cfg = config_test(131, 18130, 19131, 19231, vec![peer(130, 19230)]);
        let (_, red) = levantar(cfg).await;
        esperar_puerto(19131).await;
        red
    };
    tokio::time::sleep(Duration::from_millis(1000)).await;

    let (es_lider, _) = consultar_rol(19131).await;
    assert!(es_lider, "est 131 debe ser líder inicial");

    red_131.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_secs(12)).await;
    let (lider130, _) = consultar_rol(19130).await;
    assert!(lider130, "est 130 debe ser líder mientras 131 está offline");

    // est 131 vuelve: inicia elección y recupera el liderazgo
    red_131.do_send(SetOffline(false));
    tokio::time::sleep(Duration::from_secs(5)).await;

    let (lider131, _) = consultar_rol(19131).await;
    assert!(
        lider131,
        "est 131 debe retomar el liderazgo al volver online"
    );

    let (lider130_final, id130) = consultar_rol(19130).await;
    assert!(!lider130_final, "est 130 debe ceder el liderazgo");
    assert_eq!(id130, Some(131), "est 130 debe reconocer a 131 como líder");
}

#[actix::test]
async fn reeleccion_con_alquiler_activo() {
    levantar_pagos(18161).await;
    levantar_estacion(config_test(
        161,
        18161,
        19161,
        19261,
        vec![peer(162, 19262)],
    ))
    .await;
    let red_162 = {
        let cfg = config_test(162, 18161, 19162, 19262, vec![peer(161, 19261)]);
        let (_, red) = levantar(cfg).await;
        esperar_puerto(19162).await;
        red
    };
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // alquilar en est 161 (no-líder) mientras 162 es líder
    let (mut w, mut r) = conectar(19161).await;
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

    red_162.do_send(SetOffline(true));
    tokio::time::sleep(Duration::from_secs(12)).await;

    let (es_lider, _) = consultar_rol(19161).await;
    assert!(es_lider, "est 161 debe ser nuevo líder");

    // el alquiler sigue activo: la devolución funciona con el nuevo líder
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
        "devolución debe funcionar tras re-elección, got: {:?}",
        resp
    );
}
