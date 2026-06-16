mod actor_conexion;
pub mod actor_coordinador;
pub mod actor_red;
mod actor_slot;
pub mod config;
mod estado_local;
pub mod init;

pub use config::EstacionConfig;
pub use init::levantar;

#[cfg(test)]
mod tests;
