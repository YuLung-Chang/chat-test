package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"

	"github.com/go-redis/redis/v8"
	"github.com/gorilla/websocket"
)

const (
	COMMAND_TYPE_ACTION    = 0
	COMMAND_TYPE_MESSAGE   = 1
	COMMAND_TYPE_ROOM      = 2
	COMMAND_TYPE_ROOM_LIST = 3

	ACTION_TYPE_JOIN      = 0
	ACTION_TYPE_LEAVE     = 1
	ACTION_TYPE_MESSAGE   = 2
	ACTION_TYPE_BROADCAST = 3
	ACTION_TYPE_ROOM_LIST = 4

	ACTION_TYPE_ERROR = 1000
)

var (
	redisClient *redis.Client
	rooms       = make(map[string]*Room) // 保存所有房間
	roomsMu     sync.Mutex               // 用於保護 rooms 映射的互斥鎖
	upgrader    = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}
	maxClientsPerRoom = 32 // 每個房間最多 32 個客戶端
	ctx               = context.Background()
)

// Client 表示一個連接到伺服器的客戶端
type Client struct {
	conn *websocket.Conn
	room *Room
}

// Room 表示一個房間，包含多個客戶端
type Room struct {
	name    string
	clients map[*Client]bool
	mu      sync.Mutex
}

// Message 表示發送給客戶端的訊息格式
type Message struct {
	Type    string `json:"type"`
	Content string `json:"content"`
}

// Room 的方法，用於向房間中的所有客戶端廣播訊息
func (r *Room) broadcastMessage(message []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for client := range r.clients {
		err := client.conn.WriteMessage(websocket.TextMessage, message)
		if err != nil {
			log.Printf("error: %v", err)
			client.conn.Close()
			delete(r.clients, client)
		}
	}
}

// 將客戶端從當前房間移除
func (c *Client) leaveRoom() {
	if c.room != nil {
		c.room.mu.Lock()
		delete(c.room.clients, c)
		roomIsEmpty := len(c.room.clients) == 0
		c.room.mu.Unlock()

		// 如果房間為空，則刪除房間
		if roomIsEmpty {
			roomsMu.Lock()
			delete(rooms, c.room.name)
			roomsMu.Unlock()
		}

		c.room = nil
	}
}

// 處理客戶端連接的函數
func handleConnections(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer ws.Close()

	client := &Client{conn: ws}
	for {
		// 讀取客戶端發送的訊息
		_, msg, err := ws.ReadMessage()
		if err != nil {
			log.Printf("error: %v", err)
			// 處理客戶端斷開連接
			client.leaveRoom()
			break
		}

		var command map[string]string
		if err := json.Unmarshal(msg, &command); err != nil {
			log.Printf("error: %v", err)
			continue
		}

		// 處理不同的命令
		switch command["action"] {
		case "join":
			roomName := command["room"]
			roomsMu.Lock()
			room, ok := rooms[roomName]
			if !ok {
				room = &Room{
					name:    roomName,
					clients: make(map[*Client]bool),
				}
				rooms[roomName] = room
			}
			roomsMu.Unlock()

			// 檢查房間內是否已達最大客戶端數量
			room.mu.Lock()
			if len(room.clients) >= maxClientsPerRoom {
				errMessage := Message{
					Type:    "error",
					Content: "房間已滿",
				}
				errMessageJSON, _ := json.Marshal(errMessage)
				room.mu.Unlock()
				client.conn.WriteMessage(websocket.TextMessage, errMessageJSON)
				continue
			}
			room.mu.Unlock()

			// 先離開當前房間
			client.leaveRoom()

			// 加入新房間
			client.room = room
			room.mu.Lock()
			room.clients[client] = true
			room.mu.Unlock()

		case "leave":
			client.leaveRoom()

		case "message":
			if client.room != nil {
				message := Message{
					Type:    "room",
					Content: command["message"],
				}
				messageJSON, _ := json.Marshal(message)
				client.room.broadcastMessage(messageJSON)
			}

		case "broadcast":
			message := Message{
				Type:    "broadcast",
				Content: command["message"],
			}
			messageJSON, _ := json.Marshal(message)

			// 將廣播訊息發布到 Redis 頻道
			err := redisClient.Publish(ctx, "broadcast_channel", messageJSON).Err()
			if err != nil {
				log.Printf("error publishing to redis: %v", err)
			}

		case "list_rooms":
			// 列出所有房間名稱
			roomsMu.Lock()
			roomNames := []string{}
			for roomName := range rooms {
				roomNames = append(roomNames, roomName)
			}
			roomsMu.Unlock()

			roomListMessage := Message{
				Type:    "room_list",
				Content: fmt.Sprintf("現有房間: %v", roomNames),
			}
			roomListMessageJSON, _ := json.Marshal(roomListMessage)
			client.conn.WriteMessage(websocket.TextMessage, roomListMessageJSON)
		}
	}
}

// 訂閱 Redis 頻道以接收廣播訊息
func subscribeToRedis() {
	pubsub := redisClient.Subscribe(ctx, "broadcast_channel")
	defer pubsub.Close()

	for {
		msg, err := pubsub.ReceiveMessage(ctx)
		if err != nil {
			log.Printf("error receiving from redis: %v", err)
			continue
		}

		// 解析來自 Redis 的廣播訊息
		var message Message
		if err := json.Unmarshal([]byte(msg.Payload), &message); err != nil {
			log.Printf("error unmarshalling redis message: %v", err)
			continue
		}

		// 廣播該訊息給所有房間內的所有客戶端
		roomsMu.Lock()
		for _, room := range rooms {
			room.broadcastMessage([]byte(msg.Payload))
		}
		roomsMu.Unlock()
	}
}

// go run server.go 5050
func main() {
	// 初始化 Redis 連接
	redisClient = redis.NewClient(&redis.Options{
		Addr: "10.202.2.44:6379",
	})

	// 啟動 Redis 訂閱處理
	go subscribeToRedis()

	// 啟動 WebSocket 伺服器
	http.HandleFunc("/ws", handleConnections)

	//log.Printf("%v", os.Args)

	fmt.Println("Server started on", os.Args[1])
	err := http.ListenAndServe(":"+os.Args[1], nil)
	if err != nil {
		log.Fatal("ListenAndServe: ", err)
	}
}
