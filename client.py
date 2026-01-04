
# 需安裝 pip install websocket-client

import websocket
import threading
import json
import sys

class WebSocketClient:
    def __init__(self, server_url):
        self.server_url = server_url
        self.ws = None
        self.is_connected = False
        self.current_room = None

    def on_message(self, ws, message):
        print(f"Received message: {message}")

    def on_error(self, ws, error):
        print(f"Error: {error}")

    def on_close(self, ws, close_status_code, close_msg):
        print("Connection closed")
        self.is_connected = False

    def on_open(self, ws):
        print("Connected to server")
        self.is_connected = True

    def connect(self):
        self.ws = websocket.WebSocketApp(
            self.server_url,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close,
            on_open=self.on_open
        )
        self.thread = threading.Thread(target=self.ws.run_forever)
        self.thread.start()

    def send(self, message):
        if self.is_connected:
            self.ws.send(message)
        else:
            print("Not connected to server")

    def join_room(self, room_name):
        if self.current_room:
            self.leave_room()
        join_command = json.dumps({"action": "join", "room": room_name})
        self.send(join_command)
        self.current_room = room_name

    def leave_room(self):
        leave_command = json.dumps({"action": "leave"})
        self.send(leave_command)
        self.current_room = None

    def send_message_to_room(self, message):
        message_command = json.dumps({"action": "message", "message": message})
        self.send(message_command)

    def broadcast_message(self, message):
        broadcast_command = json.dumps({"action": "broadcast", "message": message})
        self.send(broadcast_command)

    def list_rooms(self):
        list_command = json.dumps({"action": "list_rooms"})
        self.send(list_command)

    def close(self):
        if self.is_connected:
            self.ws.close()

def main(argv):
    #client = WebSocketClient("ws://10.202.2.44:" + argv[1] + "/ws")
    client = WebSocketClient("ws://" + argv[1] + "/ws")
    client.connect()

    try:
        while True:
            command = input("Enter command (join/leave/message/broadcast/list/exit): ").strip()
            if command.startswith("join"):
                #_, room_name = command.split()
                room_name = input("Enter room name to join: ")
                client.join_room(room_name)
            elif command == "leave":
                client.leave_room()
            elif command.startswith("message"):
                #_, msg = command.split(maxsplit=1)
                msg = input("Enter message to send to room: ")
                client.send_message_to_room(msg)
            elif command.startswith("broadcast"):
                #_, msg = command.split(maxsplit=1)
                msg = input("Enter message to broadcast: ")
                client.broadcast_message(msg)
            elif command == "list":
                client.list_rooms()
            elif command == "info":
                message = json.dumps({"action": "info"})
                client.send(message)
            elif command == "exit":
                client.close()
                break
    except KeyboardInterrupt:
        client.close()

# 執行 python3 client.py 5050
if __name__ == "__main__":
    main(sys.argv)
