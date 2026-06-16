use std::fs::File;
use std::path::Path;
use std::sync::Once;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

static INIT: Once = Once::new();

/// Logger global de la aplicación basado en `tracing`.
pub struct Logger {
    verbose: bool,
    quiet: bool,
}

impl Logger {
    /// Vacía los archivos de log indicados al inicio de la sesión.
    pub fn clear_session_logs<P: AsRef<Path>>(files: &[P]) {
        for path in files {
            if let Ok(file) = File::create(path) {
                let _ = file.set_len(0);
            }
        }
    }

    /// Inicializa el logger con salida a archivo y stdout.
    /// Solo tiene efecto la primera vez que se llama (usa `Once` internamente).
    pub fn new(log_file: &str, verbose: bool, quiet: bool) -> Self {
        INIT.call_once(|| {
            let file = File::options()
                .append(true)
                .create(true)
                .open(log_file)
                .expect("No se pudo abrir el archivo de log");

            let file_layer = tracing_subscriber::fmt::layer()
                .with_writer(file)
                .with_ansi(false)
                .with_target(false)
                .with_level(true)
                .with_filter(LevelFilter::DEBUG);

            let stdout_filter = if quiet {
                LevelFilter::OFF
            } else if verbose {
                LevelFilter::DEBUG
            } else {
                LevelFilter::INFO
            };

            let stdout_layer = tracing_subscriber::fmt::layer()
                .with_writer(std::io::stdout)
                .with_ansi(true)
                .with_target(false)
                .with_filter(stdout_filter);

            tracing_subscriber::registry()
                .with(file_layer)
                .with(stdout_layer)
                .init();
        });

        Logger { verbose, quiet }
    }
    
    /// Emite un mensaje de nivel INFO.
    pub fn info(&self, message: &str) {
        if !self.quiet {
            tracing::info!("{}", message);
        }
    }

    /// Emite un mensaje de nivel WARN.
    pub fn warning(&self, message: &str) {
        tracing::warn!("{}", message);
    }

    /// Emite un mensaje de nivel ERROR.
    pub fn error(&self, message: &str) {
        tracing::error!("{}", message);
    }

    /// Emite un mensaje de nivel WARN una linea debajo.
    pub fn warning_ln(&self, message: &str) {
        print!("\n");
        tracing::warn!("{}", message);
    }

    /// Emite un mensaje de nivel ERROR una linea debajo.
    pub fn error_ln(&self, message: &str) {
        print!("\n");
        tracing::error!("{}", message);
    }
}
