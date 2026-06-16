package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
)

type Event struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type Client struct {
	channel chan Event
}

type EventHub struct {
	clients    map[*Client]bool
	register   chan *Client
	unregister chan *Client
	broadcast  chan Event
	mu         sync.RWMutex
}

func NewEventHub() *EventHub {
	return &EventHub{
		clients:    make(map[*Client]bool),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		broadcast:  make(chan Event, 50),
	}
}

func (h *EventHub) Run() {
	for {
		select {

		case c := <-h.register:
			h.mu.Lock()
			h.clients[c] = true
			h.mu.Unlock()

		case c := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[c]; ok {
				delete(h.clients, c)
				close(c.channel)
			}
			h.mu.Unlock()

		case e := <-h.broadcast:
			h.mu.RLock()
			for c := range h.clients {
				select {
				case c.channel <- e:
				default:
				}
			}
			h.mu.RUnlock()
		}
	}
}

func main() {
	r := gin.Default()

	hub := NewEventHub()
	go hub.Run()

	// UI
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html", []byte(html))
	})

	// Publish event
	r.POST("/publish", func(c *gin.Context) {
		var req Event

		if err := c.ShouldBindJSON(&req); err != nil || req.Type == "" {
			c.JSON(400, gin.H{"error": "invalid event"})
			return
		}

		hub.broadcast <- req
		c.JSON(200, gin.H{"status": "sent"})
	})

	// SSE STREAM (IMPORTANT PART)
	r.GET("/events", func(c *gin.Context) {

		client := &Client{
			channel: make(chan Event, 10),
		}

		hub.register <- client
		defer func() {
			hub.unregister <- client
		}()

		// SSE HEADERS
		c.Writer.Header().Set("Content-Type", "text/event-stream")
		c.Writer.Header().Set("Cache-Control", "no-cache")
		c.Writer.Header().Set("Connection", "keep-alive")
		c.Writer.Flush()

		notify := c.Request.Context().Done()

		for {
			select {

			case e := <-client.channel:
				data, _ := json.Marshal(e.Data)

				fmt.Fprintf(c.Writer, "event: %s\n", e.Type)
				fmt.Fprintf(c.Writer, "data: %s\n\n", data)
				c.Writer.Flush()

			case <-notify:
				return
			}
		}
	})

	r.Run(":8080")
}

// =====================
// SIMPLE UI
// =====================

const html = `
<!DOCTYPE html>
<html>
<body>
<h2>SSE EventHub</h2>

<input id="type" placeholder="type">
<input id="data" placeholder='{"msg":"hello"}'>
<button onclick="send()">Send</button>

<pre id="log"></pre>

<script>
const es = new EventSource('/events');
const log = document.getElementById('log');

es.addEventListener('message', e => {
	log.textContent += e.data + "\n";
});

es.addEventListener('notification', e => {
	log.textContent += e.data + "\n";
});

function send() {
	const type = document.getElementById('type').value;
	const data = document.getElementById('data').value;

	fetch('/publish', {
		method: 'POST',
		headers: {'Content-Type': 'application/json'},
		body: JSON.stringify({
			type,
			data: JSON.parse(data || '{}')
		})
	});
}
</script>

</body>
</html>
`
