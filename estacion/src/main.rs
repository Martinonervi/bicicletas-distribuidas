#[actix::main]
async fn main() {
    let cfg = estacion::init::cargar_config();
    let (coord, red) = estacion::init::levantar(cfg).await;
    estacion::init::escuchar_stdin(coord, red).await;
}
