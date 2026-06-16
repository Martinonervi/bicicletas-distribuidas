use std::sync::Arc;
use logger::Logger;
const PAGOS_ADDR: &str = "127.0.0.1:8081";

fn main() {
    let quiet = std::env::args().any(|a| a == "-q");
    
    Logger::clear_session_logs(&["pagos.log"]);
    let log_global = Arc::new(Logger::new("pagos.log", quiet));

    let log_global_clone = log_global.clone();

    let system = actix::System::new();
    system.block_on(async {
        pagos::run(PAGOS_ADDR, log_global_clone).await;
    });
    if let Err(e) = system.run() {
        log_global.error_ln(&format!("Error en el sistema actix: {}", e));
    }
}
