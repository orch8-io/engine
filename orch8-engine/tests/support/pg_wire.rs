//! Transparent plaintext `PostgreSQL` frontend packet accounting.
use sqlx::postgres::PgConnectOptions;
use std::{
    io,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream, UnixStream},
    task::{JoinHandle, JoinSet},
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub sync: u64,
    pub simple: u64,
    pub prepare: u64,
    pub packets: u64,
}
impl Counts {
    pub const fn exchanges(self) -> u64 {
        self.sync + self.simple
    }
}
#[derive(Default)]
struct Counters {
    sync: AtomicU64,
    simple: AtomicU64,
    prepare: AtomicU64,
    packets: AtomicU64,
    failed: AtomicBool,
}
impl Counters {
    fn snapshot(&self) -> Counts {
        assert!(
            !self.failed.load(Ordering::SeqCst),
            "PostgreSQL wire proxy failed"
        );
        Counts {
            sync: self.sync.load(Ordering::SeqCst),
            simple: self.simple.load(Ordering::SeqCst),
            prepare: self.prepare.load(Ordering::SeqCst),
            packets: self.packets.load(Ordering::SeqCst),
        }
    }
}
trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}

pub struct PgWire {
    pub url: String,
    counts: Arc<Counters>,
    accept: JoinHandle<()>,
}
impl Drop for PgWire {
    fn drop(&mut self) {
        self.accept.abort();
    }
}
impl PgWire {
    pub async fn start(database_url: &str) -> Self {
        let options = PgConnectOptions::from_str(database_url).expect("PostgreSQL connect options");
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("wire proxy listener");
        let port = listener.local_addr().unwrap().port();
        let mut url = url::Url::parse(database_url).expect("PostgreSQL URL");
        let query: Vec<_> = url
            .query_pairs()
            .filter(|(key, _)| {
                !matches!(
                    key.as_ref(),
                    "host"
                        | "port"
                        | "sslmode"
                        | "sslrootcert"
                        | "sslcert"
                        | "sslkey"
                        | "sslnegotiation"
                )
            })
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        url.set_query(None);
        url.set_host(Some("127.0.0.1")).unwrap();
        url.set_port(Some(port)).unwrap();
        url.query_pairs_mut()
            .extend_pairs(query)
            .append_pair("sslmode", "disable");
        let counts = Arc::new(Counters::default());
        let shared = Arc::clone(&counts);
        let accept = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        let (client, _) = result.expect("wire proxy accept");
                        let options = options.clone();
                        let counts = Arc::clone(&shared);
                        connections.spawn(async move {
                            let result = async {
                                let server: Box<dyn Duplex> = if let Some(socket) = options.get_socket() {
                                    Box::new(UnixStream::connect(socket.join(format!(".s.PGSQL.{}", options.get_port()))).await?)
                                } else if options.get_host().starts_with('/') {
                                    Box::new(UnixStream::connect(format!("{}/.s.PGSQL.{}", options.get_host(), options.get_port())).await?)
                                } else {
                                    Box::new(TcpStream::connect((options.get_host(), options.get_port())).await?)
                                };
                                forward(client, server, &counts).await
                            }.await;
                            if let Err(error) = result {
                                counts.failed.store(true, Ordering::SeqCst);
                                eprintln!("PostgreSQL wire proxy: {error}");
                            }
                        });
                    }
                    Some(result) = connections.join_next(), if !connections.is_empty() => {
                        if result.is_err() { shared.failed.store(true, Ordering::SeqCst); }
                    }
                }
            }
        });
        Self {
            url: url.into(),
            counts,
            accept,
        }
    }
    pub fn reset(&self) {
        self.counts.snapshot();
        for counter in [
            &self.counts.sync,
            &self.counts.simple,
            &self.counts.prepare,
            &self.counts.packets,
        ] {
            counter.store(0, Ordering::SeqCst);
        }
    }
    /// Include release/health-check traffic before taking the measurement.
    pub async fn settled(&self, pool: &sqlx::PgPool) -> Counts {
        let mut previous = self.counts.snapshot();
        let mut stable = 0;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let next = self.counts.snapshot();
            if next == previous && pool.num_idle() == 1 {
                stable += 1;
            } else {
                stable = 0;
            }
            if stable == 3 {
                return next;
            }
            previous = next;
        }
        panic!("PostgreSQL pool release traffic did not settle");
    }
}
async fn length_body<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<([u8; 4], Vec<u8>)> {
    let mut length = [0; 4];
    reader.read_exact(&mut length).await?;
    let size = u32::from_be_bytes(length);
    if !(4..=64 * 1024 * 1024).contains(&size) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid PostgreSQL packet length",
        ));
    }
    let mut body = vec![0; (size - 4) as usize];
    reader.read_exact(&mut body).await?;
    Ok((length, body))
}
async fn forward(client: TcpStream, server: Box<dyn Duplex>, counts: &Counters) -> io::Result<()> {
    let (mut input, mut output) = client.into_split();
    let (mut upstream, mut downstream) = tokio::io::split(server);
    let frontend = async {
        // Startup has a length and protocol number, with no message tag.
        let (length, body) = length_body(&mut input).await?;
        if body.get(..4) != Some(&196_608_u32.to_be_bytes()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "proxy requires plaintext protocol 3 startup",
            ));
        }
        downstream.write_all(&length).await?;
        downstream.write_all(&body).await?;
        loop {
            let tag = match input.read_u8().await {
                Ok(tag) => tag,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(error) => return Err(error),
            };
            let (length, body) = length_body(&mut input).await?;
            counts.packets.fetch_add(1, Ordering::SeqCst);
            match tag {
                b'S' => {
                    counts.sync.fetch_add(1, Ordering::SeqCst);
                }
                b'Q' => {
                    counts.simple.fetch_add(1, Ordering::SeqCst);
                }
                b'P' => {
                    counts.prepare.fetch_add(1, Ordering::SeqCst);
                }
                _ => {}
            }
            downstream.write_u8(tag).await?;
            downstream.write_all(&length).await?;
            downstream.write_all(&body).await?;
            if tag == b'X' {
                break;
            }
        }
        downstream.shutdown().await
    };
    let backend = async {
        tokio::io::copy(&mut upstream, &mut output).await?;
        Ok::<_, io::Error>(())
    };
    tokio::try_join!(frontend, backend)?;
    Ok(())
}
