package signaling

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 30 * time.Second
	maxMsgSize = 4096
)

type Client struct {
	hub  *Hub
	conn *websocket.Conn

	room string
	uid  string
	name string

	sendCh chan []byte
	once   sync.Once
}

func NewClient(hub *Hub, conn *websocket.Conn) *Client {
	return &Client{
		hub:    hub,
		conn:   conn,
		sendCh: make(chan []byte, 32),
	}
}

func (c *Client) send(data []byte) {
	select {
	case c.sendCh <- data:
	default:
		// slow client — drop
	}
}

func (c *Client) close() {
	c.once.Do(func() {
		close(c.sendCh)
		_ = c.conn.Close()
	})
}

func (c *Client) readPump() {
	defer func() {
		c.hub.leave(c)
		c.close()
	}()

	c.conn.SetReadLimit(maxMsgSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		c.handleMessage(data)
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.close()
	}()

	for {
		select {
		case msg, ok := <-c.sendCh:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// Incoming JSON messages use short keys (see protocol README).
type inMsg struct {
	T    string `json:"t"`
	Room string `json:"room"`
	UID  string `json:"uid"`
	Name string `json:"name"`
	To   string `json:"to"`
	Addr string `json:"addr"`
}

func (c *Client) handleMessage(data []byte) {
	var msg inMsg
	if err := json.Unmarshal(data, &msg); err != nil {
		c.replyErr(1000, "bad json")
		return
	}

	switch msg.T {
	case "join":
		c.handleJoin(msg)
	case "candidate":
		c.handleCandidate(msg)
	case "need_relay":
		c.handleNeedRelay(msg)
	case "leave":
		c.hub.leave(c)
	case "ping":
		out, _ := json.Marshal(map[string]string{"t": "pong"})
		c.send(out)
	default:
		c.replyErr(1001, "unknown type")
	}
}

func (c *Client) handleJoin(msg inMsg) {
	if msg.Room == "" || msg.UID == "" {
		c.replyErr(1002, "room and uid required")
		return
	}
	name := msg.Name
	if name == "" {
		name = msg.UID
	}

	c.hub.join(msg.Room, msg.UID, name, c)

	// reply with participant list
	parts := c.hub.participants(msg.Room)
	out, _ := json.Marshal(map[string]any{
		"t":            "joined",
		"room":         msg.Room,
		"participants": parts,
	})
	c.send(out)

	// notify others
	notify, _ := json.Marshal(map[string]string{
		"t":    "peer_joined",
		"uid":  msg.UID,
		"name": name,
	})
	c.hub.broadcastExcept(msg.Room, msg.UID, notify)

	log.Printf("join room=%s uid=%s name=%s peers=%d", msg.Room, msg.UID, name, len(parts))
}

func (c *Client) handleCandidate(msg inMsg) {
	if c.room == "" || msg.To == "" || msg.Addr == "" {
		return
	}
	// forward to target, add "from"
	out, _ := json.Marshal(map[string]string{
		"t":    "candidate",
		"from": c.uid,
		"to":   msg.To,
		"addr": msg.Addr,
	})
	if !c.hub.sendTo(c.room, msg.To, out) {
		c.replyErr(1003, "peer not found")
	}
}

func (c *Client) handleNeedRelay(msg inMsg) {
	// Placeholder: real relay allocation comes later.
	// For now just tell the client that relay is not available.
	out, _ := json.Marshal(map[string]any{
		"t":   "err",
		"code": 1004,
		"msg": "relay not implemented yet",
	})
	c.send(out)
	_ = msg
}

func (c *Client) replyErr(code int, message string) {
	out, _ := json.Marshal(map[string]any{
		"t":    "err",
		"code": code,
		"msg":  message,
	})
	c.send(out)
}
