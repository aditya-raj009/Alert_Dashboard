#!/usr/bin/env python3
"""
Broadcast Client - Server se connect ho aur messages receive karo
Run: python client.py
Ya server IP ke saath: python client.py 192.168.1.100
"""

import asyncio
import websockets
import json
import sys
from datetime import datetime

def log(msg, color="white"):
    colors = {
        "green": "\033[92m",
        "yellow": "\033[93m",
        "red": "\033[91m",
        "cyan": "\033[96m",
        "white": "\033[97m",
        "bold": "\033[1m",
        "reset": "\033[0m"
    }
    timestamp = datetime.now().strftime("%H:%M:%S")
    c = colors.get(color, "")
    r = colors["reset"]
    print(f"{c}[{timestamp}] {msg}{r}")

async def receive_messages(websocket):
    """Server se messages receive karo"""
    async for message in websocket:
        data = json.loads(message)
        msg_type = data.get("type")
        
        if msg_type == "welcome":
            log(f"✅ Connected! Aapka naam: {data['client_name']}", "green")
            
        elif msg_type == "broadcast":
            priority = data.get("priority", "normal")
            color = "yellow" if priority == "urgent" else "cyan"
            print("\n" + "="*50)
            log(f"📢 BROADCAST MESSAGE", "bold")
            log(f"From: {data['from']}", "white")
            log(f"Time: {data['timestamp']}", "white")
            if priority == "urgent":
                log(f"⚠️  URGENT: {data['message']}", "yellow")
            else:
                log(f"💬 {data['message']}", "cyan")
            print("="*50 + "\n")
            
        elif msg_type == "system":
            log(f"ℹ️  {data['message']} (Total connected: {data.get('connected_count', '?')})", "green")
            
        elif msg_type == "client_list":
            count = data.get("count", 0)
            log(f"📋 Connected computers: {count}", "white")
            
        elif msg_type == "pong":
            log(f"🏓 Server alive! Connected clients: {data.get('connected', '?')}", "white")

async def send_ping(websocket):
    """Har 30 second mein ping bhejo"""
    while True:
        await asyncio.sleep(30)
        try:
            await websocket.send(json.dumps({"type": "ping"}))
        except:
            break

async def connect(server_ip):
    uri = f"ws://{server_ip}:8765"
    log(f"🔌 Server se connect ho raha hoon: {uri}", "white")
    
    while True:  # Auto-reconnect
        try:
            async with websockets.connect(uri) as websocket:
                log("✅ Server se connected!", "green")
                
                # Ping aur receive dono parallel chalao
                await asyncio.gather(
                    receive_messages(websocket),
                    send_ping(websocket)
                )
                
        except ConnectionRefusedError:
            log("❌ Server nahi mila. Dobara try kar raha hoon...", "red")
            await asyncio.sleep(5)
        except websockets.exceptions.ConnectionClosed:
            log("⚠️  Connection toot gayi. Reconnect ho raha hoon...", "yellow")
            await asyncio.sleep(3)
        except KeyboardInterrupt:
            log("👋 Client band ho raha hai...", "white")
            break
        except Exception as e:
            log(f"❌ Error: {e}", "red")
            await asyncio.sleep(5)

def main():
    print("\033[1m" + "="*50)
    print("  📻 BROADCAST CLIENT")
    print("="*50 + "\033[0m")
    
    if len(sys.argv) > 1:
        server_ip = sys.argv[1]
    else:
        server_ip = input("\n  Server ka IP address daalo (ya Enter for localhost): ").strip()
        if not server_ip:
            server_ip = "localhost"
    
    print(f"\n  Connecting to: {server_ip}:8765")
    print("  Ctrl+C se band karo\n")
    
    try:
        asyncio.run(connect(server_ip))
    except KeyboardInterrupt:
        print("\n\033[93m  👋 Band ho gaya!\033[0m\n")

if __name__ == "__main__":
    main()
