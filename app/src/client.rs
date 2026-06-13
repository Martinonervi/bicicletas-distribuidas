use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter, Lines};
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::TcpStream;
pub use tipos::{MsgApp, RespEstacion, InfoEstacion};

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

    pub async fn enviar(&mut self, msg: &MsgApp) -> RespEstacion {
        let json = serde_json::to_string(msg).unwrap();
        self.writer.write_all(format!("{}\n", json).as_bytes()).await.unwrap();
        self.writer.flush().await.unwrap();
        let line = self.reader.next_line().await.unwrap().unwrap();
        serde_json::from_str(&line).unwrap()
    }
}
