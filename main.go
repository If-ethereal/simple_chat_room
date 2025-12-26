package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"hash/crc32"
	"html/template"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

var connMap = make(map[string]*websocket.Conn)
var privateConnMap = make(map[string]*websocket.Conn)
var connMutex sync.Mutex
var Node = ":8081"

//func getSessionID(user1, user2 string) string {
//	if user1 < user2 {
//		return fmt.Sprintf("%s|%s", user1, user2)
//	}
//	return fmt.Sprintf("%s|%s", user2, user1)
//}

func getPartition(sessionID string, totalPartitions int) int {
	return int(crc32.ChecksumIEEE([]byte(sessionID)) % uint32(totalPartitions))
}

func ListenKafka(ctx context.Context, name string) {

	partition := getPartition(name, 5)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{"192.168.14.176:9092"},
		Topic:     "private_talk",
		Partition: partition,
	})
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Println(err)
		}
		fmt.Println("接收到了由" + string(msg.Headers[0].Value) + "传来的信息" + string(msg.Value) + "传给" + name)
		var response map[string]interface{}
		loc, _ := time.LoadLocation("Asia/Shanghai") // 设置为东八区
		localTime := msg.Time.In(loc)                // 转换为北京时间
		if string(msg.Key) == string(msg.Headers[1].Value) {
			response = map[string]interface{}{
				"sender":    string(msg.Headers[0].Value),
				"content":   string(msg.Value),
				"yourself":  false,
				"timestamp": localTime.Format("2006/1/2 15:04"),
			}
		} else {
			response = map[string]interface{}{
				"sender":    string(msg.Headers[0].Value),
				"content":   string(msg.Value),
				"yourself":  true,
				"timestamp": localTime.Format("2006/1/2 15:04"),
			}
		}
		jsonData, _ := json.Marshal(response)
		connMutex.Lock()
		if privateConnMap[name] != nil {
			privateConnMap[name].WriteMessage(1, jsonData) //转发给对应用户
		} else {
			break
		}
		connMutex.Unlock()
	}

}
func main() {
	rdb := redis.NewClient(&redis.Options{
		Addr:     "192.168.15.10:13679",
		Password: "iodRedis",
		DB:       3, // DB 3
	})
	ctx := context.Background()
	// 测试连接
	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		fmt.Println("连接失败:", err)
		return
	}
	router := gin.Default()
	router.LoadHTMLGlob("templates/*")
	router.GET("/publicChat", func(c *gin.Context) {
		c.HTML(http.StatusOK, "websocket.html", nil)
	})
	router.GET("/login", func(c *gin.Context) {
		c.HTML(http.StatusOK, "login.html", nil)
	})
	router.GET("/construct", func(c *gin.Context) {
		c.HTML(http.StatusOK, "construct.html", nil)
	})
	router.GET("/select", func(c *gin.Context) {
		token := c.Query("token")
		c.HTML(http.StatusOK, "select.html", gin.H{"token": token})
	})
	router.POST("/login", func(c *gin.Context) {
		username := c.PostForm("username")
		token := uuid.New().String()
		rdb.Set(ctx, token, username, 60*time.Minute)
		rdb.SAdd(ctx, "user", username)
		c.JSON(200, gin.H{
			"success": true,
			"token":   token,
		})
	})

	router.GET("/privateChat", func(c *gin.Context) {
		users, err := rdb.SMembers(ctx, "user").Result()
		token := c.Query("token")
		name, err := rdb.Get(ctx, token).Result()
		if err != nil {
			fmt.Println(err)
		}
		usersJSON, _ := json.Marshal(users)
		nameJSON, _ := json.Marshal(name)
		c.HTML(http.StatusOK, "privateChat.html", gin.H{
			"usersJSON": template.JS(usersJSON),
			"nameJSON":  template.JS(nameJSON),
		})
	})

	router.GET("/echo", func(c *gin.Context) {
		token := c.Query("token")
		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		name, err := rdb.Get(ctx, token).Result()
		if err != nil {
			log.Println("无法获取用户名:", err)
			conn.Close()
			return
		}
		connMutex.Lock()
		if connMap[name] != nil {
			response := map[string]interface{}{
				"sender":  "服务器",
				"content": "你被取代了，接下来你将接收不到任何信息",
			}
			jsonData, _ := json.Marshal(response)
			connMap[name].WriteMessage(1, jsonData)
			connMap[name].Close()
		}
		connMap[name] = conn

		connMutex.Unlock()
		if err != nil {
			fmt.Println(err)
		}
		defer conn.Close()
		for {
			mt, message, err := conn.ReadMessage()
			if err != nil {
				fmt.Println(err)
				break
			}
			fmt.Printf("%s sent: %s\n", conn.RemoteAddr(), string(message))
			response := map[string]interface{}{
				"sender":  name,
				"content": string(message),
			}
			jsonData, _ := json.Marshal(response)
			connMutex.Lock()
			for _, co := range connMap {
				if co != conn {
					co.WriteMessage(mt, jsonData)
				}
			}
			connMutex.Unlock()
		}
		defer func() {
			fmt.Printf("与%s的连接断开\n", name)
			connMutex.Lock()
			delete(connMap, name)
			connMutex.Unlock()
			conn.Close()
		}()
	})
	router.GET("/websocket_private", func(c *gin.Context) { //用于服务端接收当前客户端发送的信息，并推送至对应端口频道
		writer := &kafka.Writer{
			Addr:     kafka.TCP("192.168.14.176:9092"),
			Topic:    "private_talk",
			Balancer: &kafka.Hash{},
		}
		defer writer.Close()

		token := c.Query("token")
		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		name, err := rdb.Get(ctx, token).Result() //在redis中查询token对应的用户名字
		go ListenKafka(ctx, name)
		if err != nil {
			log.Println("无法获取用户名:", err)
			conn.Close()
			return
		}
		connMutex.Lock()
		if privateConnMap[name] != nil {
			response := map[string]interface{}{
				"sender":  "服务器",
				"content": "你被取代了，接下来你将接收不到任何信息",
			}
			jsonData, _ := json.Marshal(response)
			privateConnMap[name].WriteMessage(1, jsonData)
			privateConnMap[name].Close()
		} //顶号，还没做好，目前还只能同端口号登录同一个账号才会出现顶号
		privateConnMap[name] = conn
		connMutex.Unlock()
		defer conn.Close()
		for {
			_, message, err := conn.ReadMessage() //读取用户在客户端写的信息
			if err != nil {
				fmt.Println(err)
				break
			}
			fmt.Printf("%s sent: %s\n", conn.RemoteAddr(), string(message))
			parts := strings.Split(string(message), ":")
			err = writer.WriteMessages(context.Background(),
				kafka.Message{
					Key:   []byte(parts[0]),
					Value: []byte(parts[1]),
					Headers: []kafka.Header{
						{"sender", []byte(name)},
						{"receiver", []byte(parts[0])},
					},
				})
			if err != nil {
				fmt.Println(err)
			}

			err = writer.WriteMessages(context.Background(),
				kafka.Message{
					Key:   []byte(name),
					Value: []byte(parts[1]),
					Headers: []kafka.Header{
						{"sender", []byte(parts[0])},
						{"receiver", []byte(parts[0])},
					},
				})
			if err != nil {
				fmt.Println(err)
			}
		}
		defer func() {
			fmt.Printf("与%s的连接断开\n", name)
			connMutex.Lock()
			delete(privateConnMap, name)
			connMutex.Unlock()
			conn.Close()
		}()
	})

	router.Run(":8081")
}
