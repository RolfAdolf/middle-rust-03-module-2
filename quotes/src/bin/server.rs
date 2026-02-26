use crossbeam_channel::bounded;
use log::{error, info};
use quotes::{StockQuote, Ticker};
use std::error::Error;
use std::time::Duration;
use std::fmt::{self, Formatter};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::str::FromStr;
use std::sync::{mpsc, Arc};
use std::time::{SystemTime, UNIX_EPOCH};
use std::thread;
use strum::IntoEnumIterator;

const PING_MESSAGE: &str = "PING";
const PONG_MESSAGE: &[u8] = b"PONG\n";
const SERVER_TCP_PORT: u16 = 7878;
const SERVER_BIND_ADDR: &str = "127.0.0.1";
const SERVER_UDP_BIND: &str = "0.0.0.0:0";
const PING_TIMEOUT_SECS: u64 = 5;
const GENERATOR_INTERVAL_SECS: u64 = 1;
const QUOTE_RECV_TIMEOUT_MS: u64 = 100;

#[derive(Debug, PartialEq, Eq)]
enum ServerError {
    BadRequest(String),
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            ServerError::BadRequest(msg) => write!(f, "bad request: {}", msg),
        }
    }
}

impl Error for ServerError {}

struct StreamCommand {
    tickers: Vec<Ticker>,
    dest_addr: SocketAddr,
}

impl StreamCommand {
    pub fn from_string(command: &str) -> Result<Self, ServerError> {
        let parts: Vec<&str> = command.split_whitespace().collect();

        if parts.len() < 3 || parts[0] != "STREAM" {
            return Err(ServerError::BadRequest("Invalid command".to_string()));
        }

        let address_str = if parts[1].starts_with("udp://") {
            &parts[1][6..]
        } else {
            parts[1]
        };

        let dest_addr: SocketAddr = address_str
            .parse()
            .map_err(|e| ServerError::BadRequest(format!("Invalid udp address: {address_str} ({e})")))?;

        let raw_tickers: Vec<String> = parts[2].split(',').map(|s| s.to_string()).collect();
        let mut tickers = Vec::new();
        for raw_ticker in raw_tickers {
            if let Ok(ticker) = Ticker::from_str(raw_ticker.as_str()) {
                tickers.push(ticker);
            } else {
                return Err(ServerError::BadRequest(format!("Invalid ticker: {}", raw_ticker)));
            }
        }   

        Ok(StreamCommand { tickers, dest_addr })
    }
}

fn run_generator(tx: crossbeam_channel::Sender<StockQuote>) {
    loop {
        for ticker in Ticker::iter() {
            let s = ticker.to_string();
            if let Some(quote) = generate_quote(&s) {
                let _ = tx.send(quote);
            }
        }
        thread::sleep(Duration::from_secs(GENERATOR_INTERVAL_SECS));
    }
}

fn generate_quote(ticker: &str) -> Option<StockQuote> {
    let last_price = 0.01 + rand::random::<f64>() * 1000.0;
    let volume = match ticker {
        "AAPL" | "MSFT" | "TSLA" => 1000 + (rand::random::<f64>() * 5000.0) as u32,
        _ => 100 + (rand::random::<f64>() * 1000.0) as u32,
    };
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).ok().map(|d| d.as_millis() as u64).unwrap_or(0);
    Some(StockQuote { ticker: ticker.to_string(), price: last_price, volume, timestamp })
}

fn handle_ping(socket: &UdpSocket, tx: mpsc::Sender<bool>) {
    let mut buf = [0u8; 1024];
    socket.set_read_timeout(Some(Duration::from_secs(PING_TIMEOUT_SECS))).expect("set read timeout");

    loop {
        match socket.recv_from(&mut buf) {
            Ok((size, src_addr)) => {
                let message = String::from_utf8_lossy(&buf[..size]);
                if message.trim() == PING_MESSAGE {
                    info!("[udp] PING from {src_addr}");
                    let _ = socket.send_to(PONG_MESSAGE, &src_addr);
                } else {
                    error!("[udp] invalid message from {src_addr}: {message}");
                }
            }
            Err(e) => {
                if e.kind() == std::io::ErrorKind::TimedOut {
                    info!("[udp] timeout: no PING received, stopping stream");
                    let _ = tx.send(false);
                    break;
                }
                error!("[udp] recv_from error: {}", e);
                break;
            }
        }
    }
}

fn send_quotes(socket: &UdpSocket, stop_rx: mpsc::Receiver<bool>, quote_rx: crossbeam_channel::Receiver<StockQuote>, dest_addr: SocketAddr, tickers: &[Ticker]) {
    let ticker_set: std::collections::HashSet<String> = tickers.iter().map(|t| t.to_string()).collect();
    loop {
        if stop_rx.try_recv() == Ok(false) {
            break;
        }
        match quote_rx.recv_timeout(Duration::from_millis(QUOTE_RECV_TIMEOUT_MS)) {
            Ok(quote) if ticker_set.contains(&quote.ticker) => {
                if let Err(e) = socket.send_to(quote.to_json().as_bytes(), dest_addr) {
                    error!("[udp] send_to failed: {}", e);
                }
            }
            Ok(_) => {}
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
            Err(_) => break,
        }
    }
    info!("[udp] stopped sending to {}", dest_addr);
}

fn handle_command(command: StreamCommand, clients: Arc<std::sync::Mutex<Vec<crossbeam_channel::Sender<StockQuote>>>>) {
    let socket = Arc::new(UdpSocket::bind(SERVER_UDP_BIND).expect("bind udp socket"));
    info!("STREAM start: dest_udp={} tickers={}", command.dest_addr, command.tickers.len());

    let (client_tx, client_rx) = bounded::<StockQuote>(64);
    clients.lock().unwrap().push(client_tx);

    let (stop_tx, stop_rx) = mpsc::channel();
    let socket_quotes = Arc::clone(&socket);
    let dest_addr = command.dest_addr;
    let tickers = command.tickers;
    thread::spawn(move || send_quotes(socket_quotes.as_ref(), stop_rx, client_rx, dest_addr, &tickers));
    let socket_ping = Arc::clone(&socket);
    thread::spawn(move || handle_ping(socket_ping.as_ref(), stop_tx));
}

pub fn handle_client(stream: TcpStream, clients: Arc<std::sync::Mutex<Vec<crossbeam_channel::Sender<StockQuote>>>>) {
    let peer = stream.peer_addr().ok();
    info!("client connected: {:?}", peer);
    let mut writer = stream.try_clone().expect("failed to clone stream");
    let mut reader = BufReader::new(stream);

    writer.write_all(b"Welcome to the quotes server!\nWrite your command:\n").expect("failed to write message");
    writer.flush().expect("failed to flush writer");

    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => {
                info!("client disconnected: {:?}", peer);
                return;
            }
            Ok(_) => {
                let command = line.trim();
                if command.is_empty() {
                    continue;
                }

                info!("TCP cmd from {:?}: {}", peer, command);
                
                let parse_res = StreamCommand::from_string(command);
                
                if let Err(e) = parse_res {
                    writer.write_all(format!("ERR {}\n", e).as_bytes()).expect("failed to write error");
                    let _ = writer.flush();
                    continue;
                }

                let command = parse_res.unwrap();
                let clients = clients.clone();
                let _ = writer.write_all(format!("OK streaming to {}\n", command.dest_addr).as_bytes());
                let _ = writer.flush();
                thread::spawn(move || handle_command(command, clients));
            }
            Err(e) => {
                error!("TCP read_line error from {:?}: {}", peer, e);
                return;
            }
        }
    }
}

fn main() {
    env_logger::init();
    let (gen_tx, gen_rx) = bounded::<StockQuote>(256);
    let clients: Arc<std::sync::Mutex<Vec<crossbeam_channel::Sender<StockQuote>>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let clients_fanout = Arc::clone(&clients);
    thread::spawn(move || run_generator(gen_tx));
    thread::spawn(move || {
        while let Ok(quote) = gen_rx.recv() {
            let mut vec = clients_fanout.lock().unwrap();
            vec.retain(|tx| tx.send(quote.clone()).is_ok());
        }
    });

    let addr = format!("{}:{}", SERVER_BIND_ADDR, SERVER_TCP_PORT);
    let listener = TcpListener::bind(&addr).expect("bind tcp listener");
    info!("listening on {}", addr);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let clients = Arc::clone(&clients);
                thread::spawn(move || handle_client(stream, clients));
            }
            Err(e) => error!("connection failed: {}", e),
        }
    }
}