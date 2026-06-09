use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter, Lines};
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::TcpStream;

#[derive(Serialize)]
#[serde(tag = "tipo")]
pub enum MensajeEstacion {
    ConsultarDisponibilidad { ubicacion: (f64, f64) },
    SolicitarAlquiler { user_id: String, bici_id: String },
    DevolverBici { user_id: String, bici_id: String, inicio: String, token_preauth: Option<String> },
}

#[derive(Deserialize, Debug)]
#[serde(tag = "tipo")]
pub enum RespuestaEstacion {
    DisponibilidadRes { estaciones: Vec<InfoEstacionRes> },
    AlquilerOk { bici_id: String, token_preauth: Option<String>, inicio: String },
    AlquilerError { motivo: String },
    DevolucionOk { monto: f64 },
}

#[derive(Deserialize, Debug)]
pub struct InfoEstacionRes { //hay q agregarlo al read me
    pub station_id: String,
    pub ubicacion: (f64, f64),
    pub bicis_disponibles: Vec<String>,
    pub slots_libres: usize,
}

pub struct Client {
    writer: BufWriter<WriteHalf<TcpStream>>,
    reader: Lines<BufReader<ReadHalf<TcpStream>>>,
}

impl Client {
    pub async fn conectar(addr: SocketAddr) -> Result<Self, std::io::Error> {
        let stream = TcpStream::connect(addr).await?;
        let (r, w) = tokio::io::split(stream);
        Ok(Self {
            writer: BufWriter::new(w),
            reader: BufReader::new(r).lines(),
        })
    }

    pub async fn enviar(&mut self, msg: &MensajeEstacion) -> RespuestaEstacion {
        let json = serde_json::to_string(msg).unwrap();
        self.writer.write_all(format!("{}\n", json).as_bytes()).await.unwrap();
        self.writer.flush().await.unwrap();
        let line = self.reader.next_line().await.unwrap().unwrap();
        serde_json::from_str(&line).unwrap()
    }
}
