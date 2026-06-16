use std::net::SocketAddr;
pub use tipos::{MsgApp, RespEstacion};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter, Lines};
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::TcpStream;

/// Cliente TCP que se comunica con una estación.
pub struct Client {
    writer: BufWriter<WriteHalf<TcpStream>>,
    reader: Lines<BufReader<ReadHalf<TcpStream>>>,
}

impl Client {
    /// Establece una conexión TCP con la estación en la dirección indicada.
    ///
    /// # Argumentos
    /// - `addr`: dirección de la estación a la que conectarse.
    ///
    /// # Retorna
    /// - [`Client`]: cliente conectado y listo para enviar/recibir.
    ///
    /// # Errores
    /// - [`std::io::Error`]: si falla la conexión TCP.
    pub async fn conectar(addr: SocketAddr) -> Result<Self, std::io::Error> {
        let stream = TcpStream::connect(addr).await?;
        let (r, w) = tokio::io::split(stream);
        Ok(Self {
            writer: BufWriter::new(w),
            reader: BufReader::new(r).lines(),
        })
    }

    /// Serializa y envía un mensaje a la estación.
    ///
    /// # Argumentos
    /// - `msg`: mensaje a enviar.
    ///
    /// # Errores
    /// - [`std::io::Error`]: si falla la serialización o la escritura en el socket.
    pub async fn enviar(&mut self, msg: &MsgApp) -> Result<(), std::io::Error> {
        let json = match serde_json::to_string(msg) {
            Ok(j) => j,
            Err(e) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
        };
        self.writer
            .write_all(format!("{}\n", json).as_bytes())
            .await?;
        self.writer.flush().await?;
        Ok(())
    }

    /// Espera y deserializa la próxima respuesta de la estación.
    ///
    /// # Retorna
    /// - [`RespEstacion`]: respuesta recibida de la estación.
    ///
    /// # Errores
    /// - [`std::io::Error`]: si la conexión se cierra o el mensaje es inválido.
    pub async fn recibir(&mut self) -> Result<RespEstacion, std::io::Error> {
        let line = self.reader.next_line().await?.ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "conexión cerrada")
        })?;
        match serde_json::from_str(&line) {
            Ok(resp) => Ok(resp),
            Err(e) => Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
        }
    }
}
