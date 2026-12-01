# LighiCall Server

Отдельный сигналинг-сервер для [LighiCall](https://github.com/lighicall/lighicall) (голосовой чат).

- WebSocket-комнаты
- Список участников
- Обмен UDP-адресами (candidates) для P2P
- Заготовка под relay (пока не реализован)

## Требования

- Go 1.22+

## Запуск

```bash
go mod tidy
go run ./cmd/server -addr :8080
```

Или сборка бинарника:

```bash
go build -o lighicall-server ./cmd/server
./lighicall-server -addr :8080
```

- WebSocket: `ws://127.0.0.1:8080/ws`
- Health: `http://127.0.0.1:8080/health`

## Протокол (JSON)

### Клиент → сервер

```json
{"t":"join","room":"lobby","uid":"alice","name":"Alice"}
{"t":"candidate","to":"bob","addr":"203.0.113.1:45000"}
{"t":"need_relay","to":"bob"}
{"t":"leave"}
{"t":"ping"}
```

### Сервер → клиент

```json
{"t":"joined","room":"lobby","participants":[{"uid":"bob","name":"Bob"}]}
{"t":"peer_joined","uid":"carol","name":"Carol"}
{"t":"peer_left","uid":"bob"}
{"t":"candidate","from":"alice","to":"bob","addr":"..."}
{"t":"pong"}
{"t":"err","code":1003,"msg":"peer not found"}
```

## Структура

```
cmd/server/           # main
internal/signaling/   # Hub + Client
```

## Дальше

- UDP relay / SFU
- Авторизация
- STUN-подсказки для клиентов
