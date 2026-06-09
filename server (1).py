#!/usr/bin/env python3
"""
Broadcast Server - HTTP + WebSocket dono serve karta hai
Run: python server.py
"""

import asyncio
import websockets
import json
from datetime import datetime
import socket
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
import os

connected_clients = {}
message_history = []

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="hi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Broadcast Dashboard</title>
<style>
  :root {
    --bg: #050a0f; --surface: #0a1420; --card: #0d1a28;
    --border: #1a3050; --accent: #00d4ff; --accent2: #ff6b35;
    --green: #00ff88; --red: #ff3355; --yellow: #ffd700;
    --text: #c8e0f0; --muted: #4a6a8a;
  }
  * { margin:0; padding:0; box-sizing:border-box; }
  body { font-family: sans-serif; background: var(--bg); color: var(--text); min-height:100vh; padding:16px; }
  body::before { content:''; position:fixed; inset:0; background-image: linear-gradient(rgba(0,212,255,0.03) 1px,transparent 1px),linear-gradient(90deg,rgba(0,212,255,0.03) 1px,transparent 1px); background-size:40px 40px; pointer-events:none; z-index:0; }
  .wrap { position:relative; z-index:1; max-width:700px; margin:0 auto; }
  header { display:flex; align-items:center; justify-content:space-between; padding:16px 20px; background:var(--surface); border:1px solid var(--border); border-radius:12px; margin-bottom:16px; }
  .logo h1 { font-size:18px; color:var(--accent); letter-spacing:2px; }
  .logo p { font-size:11px; color:var(--muted); }
  #status { display:flex; align-items:center; gap:8px; padding:6px 14px; border-radius:20px; font-size:13px; font-weight:600; border:1px solid var(--border); }
  #status.on { background:rgba(0,255,136,0.1); border-color:var(--green); color:var(--green); }
  #status.off { background:rgba(255,51,85,0.1); border-color:var(--red); color:var(--red); }
  .dot { width:8px; height:8px; border-radius:50%; background:currentColor; animation:blink 1s infinite; }
  @keyframes blink { 0%,100%{opacity:1} 50%{opacity:0.3} }
  .panel { background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:20px; margin-bottom:16px; }
  .panel h3 { font-size:12px; text-transform:uppercase; letter-spacing:2px; color:var(--muted); margin-bottom:14px; }
  .stats { display:grid; grid-template-columns:repeat(3,1fr); gap:12px; margin-bottom:16px; }
  .stat { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:16px; text-align:center; }
  .stat-val { font-size:36px; font-weight:700; }
  .stat-val.blue { color:var(--accent); }
  .stat-val.orange { color:var(--accent2); }
  .stat-val.green { color:var(--green); font-size:18px; padding-top:8px; }
  .stat-lbl { font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:1px; margin-top:4px; }
  textarea { width:100%; background:var(--card); border:1px solid var(--border); color:var(--text); padding:14px; border-radius:8px; font-size:15px; resize:vertical; min-height:100px; outline:none; }
  textarea:focus { border-color:var(--accent); }
  .row { display:flex; gap:10px; margin-top:10px; }
  select { background:var(--card); border:1px solid var(--border); color:var(--text); padding:10px 12px; border-radius:8px; font-size:13px; outline:none; }
  .btn { padding:10px 20px; border-radius:8px; border:none; font-size:14px; font-weight:700; cursor:pointer; letter-spacing:1px; text-transform:uppercase; transition:all 0.2s; }
  .btn-send { flex:1; background:var(--accent); color:#000; }
  .btn-send:hover { background:#00b8d9; }
  .btn-send:disabled { opacity:0.4; cursor:not-allowed; }
  .quick { margin-top:14px; }
  .qbtn { display:inline-block; background:var(--card); border:1px solid var(--border); color:var(--text); padding:5px 12px; border-radius:16px; font-size:12px; cursor:pointer; margin:3px; transition:all 0.2s; }
  .qbtn:hover { border-color:var(--accent); color:var(--accent); }
  #log { max-height:250px; overflow-y:auto; display:flex; flex-direction:column; gap:6px; }
  .entry { display:flex; gap:10px; padding:8px 12px; background:var(--card); border-radius:7px; border-left:3px solid var(--border); animation:slide 0.3s ease; font-size:13px; }
  @keyframes slide { from{opacity:0;transform:translateX(-8px)} to{opacity:1;transform:translateX(0)} }
  .entry.bc { border-left-color:var(--accent); }
  .entry.sys { border-left-color:var(--green); }
  .entry.urg { border-left-color:var(--yellow); }
  .etime { font-size:10px; color:var(--muted); white-space:nowrap; margin-top:2px; font-family:monospace; }
  #clients-list { display:flex; flex-direction:column; gap:7px; margin-top:10px; }
  .ci { display:flex; align-items:center; gap:10px; padding:9px 12px; background:var(--card); border-radius:7px; border:1px solid var(--border); animation:slide 0.3s ease; }
  .cdot { width:9px; height:9px; border-radius:50%; background:var(--green); flex-shrink:0; animation:blink 2s infinite; }
  .empty { text-align:center; color:var(--muted); padding:20px; font-size:13px; }
  ::-webkit-scrollbar { width:3px; }
  ::-webkit-scrollbar-thumb { background:var(--border); border-radius:3px; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div class="logo"><h1>📡 BROADCAST</h1><p>Network Message Controller</p></div>
    <div id="status" class="off"><span class="dot"></span><span id="stxt">Disconnected</span></div>
  </header>

  <div class="stats">
    <div class="stat"><div class="stat-lbl">Connected</div><div class="stat-val blue" id="cc">0</div></div>
    <div class="stat"><div class="stat-lbl">Sent</div><div class="stat-val orange" id="mc">0</div></div>
    <div class="stat"><div class="stat-lbl">Server</div><div class="stat-val green" id="ss">⚫ OFF</div></div>
  </div>

  <div class="panel">
    <h3>✍️ Message Likho</h3>
    <textarea id="msg" placeholder="Yahan likho... (Ctrl+Enter se bhejo)" maxlength="500"></textarea>
    <div class="row">
      <select id="pri"><option value="normal">📢 Normal</option><option value="urgent">⚠️ Urgent</option></select>
      <button class="btn btn-send" id="sbtn" onclick="send()" disabled>🚀 Sabko Bhejo</button>
    </div>
    <div class="quick">
      <span class="qbtn" onclick="set('Meeting shuru hone wali hai - sab ready ho jao!')">📅 Meeting</span>
      <span class="qbtn" onclick="set('Lunch break - 30 minute mein wapas aao')">🍔 Lunch</span>
      <span class="qbtn" onclick="set('System update ho raha hai - kaam save kar lo!')">💾 Update</span>
      <span class="qbtn" onclick="set('Server restart hoga - 5 min mein log out ho jao')">🔄 Restart</span>
      <span class="qbtn" onclick="set('Network maintenance chal raha hai')">🔧 Maintenance</span>
    </div>
  </div>

  <div class="panel">
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:14px">
      <h3 style="margin:0">📋 Activity Log</h3>
      <span class="qbtn" onclick="document.getElementById('log').innerHTML=''">Clear</span>
    </div>
    <div id="log"><div class="empty">Server se auto-connect ho raha hai...</div></div>
  </div>

  <div class="panel">
    <h3>💻 Connected Computers</h3>
    <div id="clients-list"><div class="empty">Koi connected nahi — doosre computers pe client.py run karo</div></div>
  </div>
</div>

<script>
let ws, mc=0;
function connect(){
  const host = location.hostname;
  ws = new WebSocket('ws://'+host+':8765');
  ws.onopen=()=>{ setOn(true); addLog('✅ Server se connected!','sys'); document.getElementById('sbtn').disabled=false; ws.send(JSON.stringify({type:'get_clients'})); };
  ws.onmessage=e=>{ const d=JSON.parse(e.data); handle(d); };
  ws.onclose=()=>{ setOn(false); document.getElementById('sbtn').disabled=true; addLog('🔴 Connection toot gayi — reconnect ho raha hoon...','sys'); updateClients([]); setTimeout(connect,3000); };
  ws.onerror=()=>{ addLog('❌ Connection error!','sys'); };
}
function handle(d){
  if(d.type==='welcome') addLog('👋 Connected: '+d.client_name,'sys');
  else if(d.type==='client_list'){ updateClients(d.clients); document.getElementById('cc').textContent=d.count; }
  else if(d.type==='system'){ addLog(d.message,'sys'); if(d.connected_count!==undefined) document.getElementById('cc').textContent=d.connected_count; }
  else if(d.type==='broadcast'){ addLog((d.priority==='urgent'?'⚠️ ':'📢 ')+'Sent: "'+d.message+'"', d.priority==='urgent'?'urg':'bc'); }
}
function send(){
  const m=document.getElementById('msg').value.trim();
  if(!m||!ws||ws.readyState!==1) return;
  ws.send(JSON.stringify({type:'dashboard',message:m,priority:document.getElementById('pri').value}));
  mc++; document.getElementById('mc').textContent=mc;
  document.getElementById('msg').value='';
}
function set(t){ document.getElementById('msg').value=t; document.getElementById('msg').focus(); }
function setOn(on){
  document.getElementById('status').className=on?'on':'off';
  document.getElementById('stxt').textContent=on?'Connected':'Disconnected';
  document.getElementById('ss').textContent=on?'🟢 ON':'⚫ OFF';
}
function updateClients(arr){
  const c=document.getElementById('clients-list');
  c.innerHTML=arr.length?arr.map(x=>'<div class="ci"><div class="cdot"></div><div><b>'+x.name+'</b></div></div>').join(''):'<div class="empty">Koi connected nahi</div>';
}
function addLog(t,type='bc'){
  const l=document.getElementById('log');
  const e=l.querySelector('.empty'); if(e) e.remove();
  const d=document.createElement('div');
  d.className='entry '+type;
  const now=new Date().toLocaleTimeString('en-IN');
  d.innerHTML='<div class="etime">'+now+'</div><div>'+t+'</div>';
  l.insertBefore(d,l.firstChild);
  while(l.children.length>40) l.removeChild(l.lastChild);
}
document.getElementById('msg').addEventListener('keydown',e=>{ if(e.ctrlKey&&e.key==='Enter') send(); });
connect();
</script>
</body>
</html>"""

def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")

async def broadcast_to_all(message_data, sender_id=None):
    if not connected_clients:
        return
    message_json = json.dumps(message_data)
    disconnected = []
    for client_id, (ws, name) in connected_clients.items():
        try:
            await ws.send(message_json)
        except:
            disconnected.append(client_id)
    for client_id in disconnected:
        if client_id in connected_clients:
            del connected_clients[client_id]

async def handler(websocket):
    client_id = id(websocket)
    client_name = f"Computer-{len(connected_clients) + 1}"

    await websocket.send(json.dumps({
        "type": "welcome", "client_id": client_id,
        "client_name": client_name,
        "timestamp": datetime.now().strftime("%H:%M:%S")
    }))

    await broadcast_to_all({
        "type": "system",
        "message": f"🟢 {client_name} connected!",
        "connected_count": len(connected_clients) + 1,
        "timestamp": datetime.now().strftime("%H:%M:%S")
    })

    connected_clients[client_id] = (websocket, client_name)
    log(f"Naya client: {client_name} | Total: {len(connected_clients)}")
    await send_client_list()

    try:
        async for message in websocket:
            data = json.loads(message)
            if data.get("type") == "dashboard":
                broadcast_msg = {
                    "type": "broadcast", "from": "📡 Dashboard",
                    "message": data["message"],
                    "timestamp": datetime.now().strftime("%H:%M:%S"),
                    "priority": data.get("priority", "normal")
                }
                message_history.append(broadcast_msg)
                await broadcast_to_all(broadcast_msg)
                log(f"Broadcast: {data['message'][:50]}")
            elif data.get("type") == "ping":
                await websocket.send(json.dumps({"type": "pong", "connected": len(connected_clients)}))
            elif data.get("type") == "get_clients":
                await send_client_list()
    except:
        pass
    finally:
        if client_id in connected_clients:
            del connected_clients[client_id]
        log(f"Client gaya: {client_name} | Remaining: {len(connected_clients)}")
        await broadcast_to_all({
            "type": "system",
            "message": f"🔴 {client_name} disconnected",
            "connected_count": len(connected_clients),
            "timestamp": datetime.now().strftime("%H:%M:%S")
        })
        await send_client_list()

async def send_client_list():
    clients_info = [{"id": cid, "name": name} for cid, (_, name) in connected_clients.items()]
    await broadcast_to_all({"type": "client_list", "clients": clients_info, "count": len(clients_info)})

class DashboardHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(DASHBOARD_HTML.encode("utf-8"))
    def log_message(self, format, *args):
        pass  # HTTP logs band

def start_http_server(ip, port=8080):
    httpd = HTTPServer(("0.0.0.0", port), DashboardHandler)
    log(f"HTTP server chal raha hai port {port} pe")
    httpd.serve_forever()

async def main():
    hostname = socket.gethostname()
    try:
        local_ip = socket.gethostbyname(hostname)
    except:
        local_ip = "localhost"

    print("=" * 60)
    print("  🚀 BROADCAST SERVER SHURU HO GAYA!")
    print("=" * 60)
    print(f"\n  📡 Server IP      : {local_ip}")
    print(f"  🔌 WebSocket Port : 8765")
    print(f"  🌐 Dashboard URL  : http://{local_ip}:8080")
    print(f"\n  Phone mein browser mein kholо:")
    print(f"  👉  http://{local_ip}:8080")
    print(f"\n  Doosre computers pe run karo:")
    print(f"  👉  python client.py {local_ip}")
    print("=" * 60)
    print("\n  Ctrl+C se band karo\n")

    # HTTP server alag thread mein
    t = threading.Thread(target=start_http_server, args=(local_ip,), daemon=True)
    t.start()

    async with websockets.serve(handler, "0.0.0.0", 8765):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
