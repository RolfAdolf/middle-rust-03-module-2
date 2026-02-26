use clap::Parser;
use log::{error, info};
use quotes::{StockQuote, Ticker};
use std::fmt;
use std::time::Duration;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{AddrParseError, SocketAddr, TcpStream, UdpSocket};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::thread;

const PING_INTERVAL_SECS: u64 = 2;
const TCP_READ_TIMEOUT_SECS: u64 = 3;
const TCP_KEEPALIVE_TIME_SECS: u64 = 10;
const TCP_KEEPALIVE_INTERVAL_SECS: u64 = 5;

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(long = "server-addr")]
    server_addr: String,

    #[arg(long = "udp-port")]
    udp_port: u16,

    #[arg(long = "tickers-file")]
    tickers_file: String,
}

#[derive(Debug, PartialEq, Eq)]
enum ClientError {
    InvalidFileContent(String),
    InvalidAddress(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::InvalidFileContent(e) => write!(f, "invalid file content: {}", e),
            ClientError::InvalidAddress(e) => write!(f, "invalid address: {}", e),
        }
    }
}

struct ClientCommand {
    server_addr: String,
    udp_port: u16,
    tickers: Vec<Ticker>,
}

impl ClientCommand {
    pub fn from_args(args: &Args) -> Result<Self, ClientError> {
        let tickers = parse_file_content(&args.tickers_file)?;
        Ok(ClientCommand {
            server_addr: args.server_addr.clone(),
            udp_port: args.udp_port,
            tickers,
        })
    }

    pub fn get_stream_command(&self) -> String {
        format!(
            "STREAM 127.0.0.1:{} {}",
            self.udp_port,
            self.tickers
                .iter()
                .map(|t| t.to_string())
                .collect::<Vec<String>>()
                .join(",")
        )
    }

    pub fn parse_addr(&self) -> Result<SocketAddr, ClientError> {
        self.server_addr
            .parse()
            .map_err(|e: AddrParseError| ClientError::InvalidAddress(e.to_string()))
    }
}

fn parse_file_content(file_path: &str) -> Result<Vec<Ticker>, ClientError> {
    let file_content = std::fs::read_to_string(file_path)
        .map_err(|e| ClientError::InvalidFileContent(e.to_string()))?;
    let tickers_raw: Vec<String> = file_content
        .split(|c| c == ',' || c == '\n' || c == '\r')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if tickers_raw.is_empty() {
        return Err(ClientError::InvalidFileContent("no tickers found".to_string()));
    }
    let mut tickers = Vec::new();
    for raw in tickers_raw {
        let t = Ticker::from_str(raw.as_str())
            .map_err(|_| ClientError::InvalidFileContent(format!("invalid ticker: {raw}")))?;
        tickers.push(t);
    }
    Ok(tickers)
}

fn connect(addr: &SocketAddr) -> io::Result<TcpStream> {
    info!("connecting to {}...", addr);
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    socket.set_keepalive(true)?;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    socket.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(TCP_KEEPALIVE_TIME_SECS))
            .with_interval(Duration::from_secs(TCP_KEEPALIVE_INTERVAL_SECS)),
    )?;
    socket.connect(&(*addr).into())?;
    let stream: TcpStream = socket.into();
    stream.set_read_timeout(Some(Duration::from_secs(TCP_READ_TIMEOUT_SECS)))?;
    Ok(stream)
}

fn run_ping_udp(socket: Arc<UdpSocket>, server_udp: Arc<Mutex<Option<SocketAddr>>>) {
    loop {
        thread::sleep(Duration::from_secs(PING_INTERVAL_SECS));
        if let Ok(guard) = server_udp.lock() {
            if let Some(addr) = *guard {
                let _ = socket.send_to(b"PING", addr);
            }
        }
    }
}

fn run(command: &ClientCommand) {
    let tcp_addr = command.parse_addr().expect("failed to parse address");
    let stream = connect(&tcp_addr).expect("failed to connect");

    let mut writer = stream.try_clone().expect("clone stream");
    let mut reader = BufReader::new(stream);

    let stream_cmd = command.get_stream_command();
    writer.write_all(format!("{stream_cmd}\n").as_bytes()).expect("write");
    writer.flush().expect("flush");

    let mut line = String::new();
    reader.read_line(&mut line).expect("read");
    print!("{}", line);
    if line.starts_with("ERR") {
        return;
    }

    let udp_socket =
        Arc::new(UdpSocket::bind(("0.0.0.0", command.udp_port)).expect("bind udp"));
    let server_udp: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));
    let ticker_set: std::collections::HashSet<String> =
        command.tickers.iter().map(|t| t.to_string()).collect();

    let udp_ping = Arc::clone(&udp_socket);
    let server_udp_ping = Arc::clone(&server_udp);
    thread::spawn(move || run_ping_udp(udp_ping, server_udp_ping));

    let mut buf = [0u8; 2048];
    loop {
        match udp_socket.recv_from(&mut buf) {
            Ok((size, src_addr)) => {
                {
                    let mut g = server_udp.lock().unwrap();
                    if g.is_none() {
                        *g = Some(src_addr);
                    }
                }
                let msg = String::from_utf8_lossy(&buf[..size]);
                if let Ok(quote) = msg.parse::<StockQuote>() {
                    if ticker_set.contains(&quote.ticker) {
                        println!("{}", quote.to_json());
                    }
                }
            }
            Err(e) => {
                error!("udp recv error: {}", e);
                break;
            }
        }
    }
}

fn main() {
    env_logger::init();
    let args = Args::parse();
    let command = ClientCommand::from_args(&args).expect("failed to parse command");
    run(&command);
}
