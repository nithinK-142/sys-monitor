package main

import (
	"context"
	"encoding/json/v2"
	"log"
	"net/http"
	"sync"

	"github.com/coder/websocket"
)

type Message struct {
	Message string `json:"message"`
}

var (
	clients   = make(map[*websocket.Conn]bool)
	clientsMu sync.RWMutex
)

func Broadcast(message []byte) {
	clientsMu.RLock()
	defer clientsMu.RUnlock()

	for conn := range clients {
		err := conn.Write(context.Background(), websocket.MessageText, message)
		if err != nil {
			log.Println("Error sending response:", err)
			return
		}
	}
}

func logClientStatus(event string) {
	clientsMu.RLock()
	count := len(clients)
	clientsMu.RUnlock()

	log.Printf("Client %s | Connected clients: %d", event, count)
}

func main() {

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "./index.html")
	})

	http.HandleFunc("/chat", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			OriginPatterns: []string{"127.0.0.1:5500", "localhost:5500"},
		})
		if err != nil {
			log.Println("WebSocket connection error:", err)
			return
		}
		defer conn.CloseNow()

		clientsMu.Lock()
		clients[conn] = true
		clientsMu.Unlock()

		logClientStatus("connected")

		defer func() {
			clientsMu.Lock()
			delete(clients, conn)
			clientsMu.Unlock()

			logClientStatus("disconnected")
		}()

		log.Println("WebSocket Connection Established....")

		ctx := context.Background()

		for {
			dataType, data, err := conn.Read(ctx)
			if err != nil {
				log.Println("WebSocket disconnected:", err)
				return
			}

			msg := Message{}
			if err := json.Unmarshal(data, &msg); err != nil {
				log.Println(err)
				continue
			}

			log.Println("Received:", msg, dataType)

			reply, err := json.Marshal(msg)
			if err != nil {
				log.Println(err)
				continue
			}

			Broadcast(reply)
		}
	})

	log.Println("Listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", http.DefaultServeMux))
}
