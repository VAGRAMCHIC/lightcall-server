package signaling

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Hub manages rooms and peer connections.
type Hub struct {
	mu    sync.RWMutex
	rooms map[string]map[string]*Client // room -> uid -> client
}

func NewHub() *Hub {
	return &Hub{
		rooms: make(map[string]map[string]*Client),
	}
}

func (h *Hub) HandleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade:", err)
		return
	}
	client := NewClient(h, conn)
	go client.writePump()
	client.readPump()
}

func (h *Hub) join(room, uid, name string, c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.rooms[room] == nil {
		h.rooms[room] = make(map[string]*Client)
	}
	// kick old connection with same uid
	if old, ok := h.rooms[room][uid]; ok && old != c {
		old.close()
	}
	c.room = room
	c.uid = uid
	c.name = name
	h.rooms[room][uid] = c
}

func (h *Hub) leave(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c.room == "" || c.uid == "" {
		return
	}
	if peers, ok := h.rooms[c.room]; ok {
		if peers[c.uid] == c {
			delete(peers, c.uid)
		}
		if len(peers) == 0 {
			delete(h.rooms, c.room)
		} else {
			// notify others
			msg, _ := json.Marshal(map[string]any{
				"t":   "peer_left",
				"uid": c.uid,
			})
			for _, p := range peers {
				p.send(msg)
			}
		}
	}
	c.room = ""
	c.uid = ""
}

func (h *Hub) participants(room string) []map[string]string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var list []map[string]string
	for uid, c := range h.rooms[room] {
		list = append(list, map[string]string{
			"uid":  uid,
			"name": c.name,
		})
	}
	return list
}

func (h *Hub) broadcastExcept(room, exceptUID string, data []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for uid, c := range h.rooms[room] {
		if uid != exceptUID {
			c.send(data)
		}
	}
}

func (h *Hub) sendTo(room, targetUID string, data []byte) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if peers, ok := h.rooms[room]; ok {
		if c, ok := peers[targetUID]; ok {
			c.send(data)
			return true
		}
	}
	return false
}
