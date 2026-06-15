mod actor_slot;
pub mod actor_coordinador;
pub mod config;
pub mod actor_red;
mod actor_conexion;
mod estado_local;

use actix::{Actor, Addr, AsyncContext};
use actor_coordinador::ActorCoordinador;
use actor_red::ActorRed;
use actor_conexion::ConexionActor;
pub use config::EstacionConfig;

//levanta el cordinador, el actor_red, y el listener de conexiones de la app
pub async fn levantar(cfg: EstacionConfig) -> (Addr<ActorCoordinador>, Addr<ActorRed>) {
    let pagos_addr = cfg.pagos_addr.parse().unwrap();
    let puerto_app = cfg.puerto_app;
    let puerto_estaciones = cfg.puerto_estaciones;

    let mut red_slot: Option<Addr<ActorRed>> = None;
    let coord_addr = ActorCoordinador::create(|ctx| {
        let red = ActorRed::new(pagos_addr, puerto_estaciones, ctx.address()).start();
        red_slot = Some(red.clone());
        ActorCoordinador::new(cfg, red)
    });
    let red_addr = red_slot.unwrap();

    tokio::spawn(escuchar_app(coord_addr.clone(), puerto_app));
    (coord_addr, red_addr)
}

async fn escuchar_app(coord: Addr<ActorCoordinador>, puerto_app: u16) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", puerto_app)).await.unwrap();
    let arbiter = actix::Arbiter::current();
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let (reader, writer) = socket.into_split();
        let coord = coord.clone();
        arbiter.spawn(async move {
            ConexionActor::new(reader, writer, coord).start();
        });
    }
}

#[cfg(test)]
mod tests;

