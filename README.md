# Стриминг котировок

## Как протестировать

### Сборка

```bash
cargo build
```

### Терминал 1 — сервер

```bash
cargo run --bin server
```

Сервер слушает TCP на `127.0.0.1:7878`.

### Терминал 2 — клиент

```bash
cargo run --bin client -- \
  --server-addr 127.0.0.1:7878 \
  --udp-port 34254 \
  --tickers-file examples/tickers.txt
```

- `--server-addr` — адрес и порт сервера
- `--udp-port` — порт для приёма котировок по UDP
- `--tickers-file` — файл с тикерами (по одному на строку)

После запуска в консоль выводятся котировки
