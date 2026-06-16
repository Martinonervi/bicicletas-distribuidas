const PAGOS_ADDR: &str = "127.0.0.1:8081";

fn main() {
    let system = actix::System::new();
    system.block_on(async {
        pagos::run(PAGOS_ADDR).await;
    });
    if let Err(e) = system.run() {
        eprintln!("Error en el sistema actix: {}", e);
    }
}
