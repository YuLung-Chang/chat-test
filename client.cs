using UnityEngine;
using WebSocketSharp;
using System;

// 需要安裝 WebSocketSharp
// https://github.com/sta/websocket-sharp

public class WebSocketClient : MonoBehaviour
{
    private WebSocket ws;
    public string serverUrl = "ws://10.202.2.44:5050/ws";

    void Start()
    {
        ws = new WebSocket(serverUrl);

        // 设置接收消息的事件处理程序
        ws.OnMessage += (sender, e) =>
        {
            Debug.Log("Message from server: " + e.Data);
            HandleMessage(e.Data);
        };

        ws.Connect();
    }

    // 加入房间
    public void JoinRoom(string roomName)
    {
        var joinCommand = new
        {
            action = "join",
            room = roomName
        };
        ws.Send(JsonUtility.ToJson(joinCommand));
    }

    // 发送消息到房间
    public void SendMessageToRoom(string message)
    {
        var messageCommand = new
        {
            action = "message",
            message = message
        };
        ws.Send(JsonUtility.ToJson(messageCommand));
    }

    // 发送广播消息
    public void BroadcastMessage(string message)
    {
        var broadcastCommand = new
        {
            action = "broadcast",
            message = message
        };
        ws.Send(JsonUtility.ToJson(broadcastCommand));
    }

    // 处理接收到的消息
    private void HandleMessage(string data)
    {
        var message = JsonUtility.FromJson<ServerMessage>(data);
        if (message != null)
        {
            switch (message.type)
            {
                case "room":
                    Debug.Log("Room message: " + message.content);
                    // 处理房间内消息
                    break;
                case "broadcast":
                    Debug.Log("Broadcast message: " + message.content);
                    // 处理广播消息
                    break;
            }
        }
    }

    // ServerMessage 类用于解析服务器发送的消息
    [Serializable]
    private class ServerMessage
    {
        public string type;
        public string content;
    }

    void OnDestroy()
    {
        if (ws != null)
        {
            ws.Close();
        }
    }
}
