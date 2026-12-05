package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"sync"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"
)

func main() {
	ctx := context.Background()

	redisChan := "ws-chat"
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	rdb := redis.NewClient(&redis.Options{})
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}

	pubsub := rdb.Subscribe(ctx, redisChan)
	defer pubsub.Close()

	if _, err := pubsub.Receive(ctx); err != nil {
		log.Fatal(err)
	}

	var mu sync.Mutex
	clients := make(map[*websocket.Conn]bool)

	// broadcast messages to clients
	go func() {
		for msg := range pubsub.Channel() {
			mu.Lock()
			for conn := range clients {
				if err := conn.Write(ctx, websocket.MessageText, []byte(msg.Payload)); err != nil {
					delete(clients, conn)
					conn.CloseNow()
				}
			}
			mu.Unlock()
		}
	}()

	http.HandleFunc("/chat", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer conn.CloseNow()

		mu.Lock()
		clients[conn] = true
		mu.Unlock()

		defer func() {
			mu.Lock()
			delete(clients, conn)
			mu.Unlock()
		}()

		for {
			_, message, err := conn.Read(r.Context())
			if err != nil {
				return
			}

			if err := rdb.Publish(r.Context(), redisChan, message).Err(); err != nil {
				log.Println(err)
				return
			}
		}
	})

	http.Handle("/", http.FileServer(http.Dir(".")))

	log.Println("Listening on :" + port)
	log.Fatal(http.ListenAndServe(":"+port, http.DefaultServeMux))
}
