#[actix::main]
async fn main() {
    let (cfg, quiet) = estacion::init::cargar_config();
    let (coord, red) = estacion::init::levantar(cfg, quiet).await;
    estacion::init::escuchar_stdin(coord, red, quiet).await;
}
