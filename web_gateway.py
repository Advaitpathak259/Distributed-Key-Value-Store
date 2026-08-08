#!/usr/bin/env python3
import http.server
import socketserver
import json
import socket
import urllib.parse
import os
import sys

PORT = 8080
DEFAULT_NODES = [
    {"id": 1, "port": 8001},
    {"id": 2, "port": 8002},
    {"id": 3, "port": 8003}
]

def send_tcp_rpc(host, port, json_obj, timeout=1.5):
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(timeout)
        s.connect((host, port))
        
        payload = json.dumps(json_obj)
        msg_bytes = payload.encode('utf-8')
        length_header = len(msg_bytes).to_bytes(4, byteorder='big')
        
        s.sendall(length_header + msg_bytes)
        
        raw_len = s.recv(4)
        if not raw_len or len(raw_len) < 4:
            s.close()
            return None
        
        msg_len = int.from_bytes(raw_len, byteorder='big')
        chunks = []
        bytes_recd = 0
        while bytes_recd < msg_len:
            chunk = s.recv(min(msg_len - bytes_recd, 4096))
            if not chunk:
                break
            chunks.append(chunk)
            bytes_recd += len(chunk)
        
        s.close()
        response_str = b''.join(chunks).decode('utf-8')
        return json.loads(response_str)
    except Exception as e:
        return None

class RaftGatewayHandler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        ui_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ui")
        super().__init__(*args, directory=ui_dir, **kwargs)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/cluster/status":
            self.handle_cluster_status(parsed.query)
        else:
            super().do_GET()

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/kv/command":
            self.handle_kv_command()
        else:
            self.send_error(404, "Endpoint not found")

    def handle_cluster_status(self, query_str):
        query_params = urllib.parse.parse_qs(query_str)
        ports_param = query_params.get('ports', ['8001,8002,8003'])[0]
        ports = [int(p.strip()) for p in ports_param.split(',') if p.strip().isdigit()]

        node_statuses = []
        for index, port in enumerate(ports, start=1):
            req = {"rpc": "StatusQuery"}
            res = send_tcp_rpc("127.0.0.1", port, req)
            if res and res.get("status") == "OK":
                kv_raw = res.get("kvStore", "")
                kv_items = []
                if kv_raw:
                    for item in kv_raw.split("|||"):
                        if ":::" in item:
                            k, v = item.split(":::", 1)
                            kv_items.append({"key": k, "value": v})

                log_raw = res.get("logs", "")
                log_items = []
                if log_raw:
                    for entry in log_raw.split("|||"):
                        parts = entry.split(":::", 2)
                        if len(parts) >= 3:
                            log_items.append({
                                "term": int(parts[0]),
                                "index": int(parts[1]),
                                "command": parts[2]
                            })

                node_statuses.append({
                    "id": int(res.get("nodeId", index)),
                    "port": port,
                    "online": True,
                    "role": res.get("role", "FOLLOWER"),
                    "currentTerm": int(res.get("currentTerm", 0)),
                    "votedFor": int(res.get("votedFor", -1)),
                    "leaderId": int(res.get("leaderId", -1)),
                    "commitIndex": int(res.get("commitIndex", 0)),
                    "lastApplied": int(res.get("lastApplied", 0)),
                    "logSize": int(res.get("logSize", 0)),
                    "kvStore": kv_items,
                    "logs": log_items
                })
            else:
                node_statuses.append({
                    "id": index,
                    "port": port,
                    "online": False,
                    "role": "OFFLINE",
                    "currentTerm": 0,
                    "votedFor": -1,
                    "leaderId": -1,
                    "commitIndex": 0,
                    "lastApplied": 0,
                    "logSize": 0,
                    "kvStore": [],
                    "logs": []
                })

        self.send_json_response({"nodes": node_statuses})

    def handle_kv_command(self):
        content_length = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(content_length).decode('utf-8')
        try:
            data = json.loads(body)
        except Exception:
            self.send_error(400, "Invalid JSON body")
            return

        action = data.get("action", "").upper()
        key = data.get("key", "")
        value = data.get("value", "")
        ports = data.get("ports", [8001, 8002, 8003])

        req = {
            "rpc": "ClientQuery",
            "action": action,
            "key": key,
            "value": value
        }

        attempts = []
        success = False
        final_resp = None

        for port in ports:
            res = send_tcp_rpc("127.0.0.1", port, req)
            if res:
                status = res.get("status", "")
                if status == "OK":
                    success = True
                    final_resp = {
                        "success": True,
                        "status": "OK",
                        "action": action,
                        "key": key,
                        "value": res.get("value", value),
                        "executedOnPort": port
                    }
                    break
                elif status == "NOT_LEADER":
                    leader_id = res.get("leaderId", -1)
                    attempts.append(f"Port {port} (Not Leader, Leader ID: {leader_id})")
                else:
                    attempts.append(f"Port {port} returned: {status}")
            else:
                attempts.append(f"Port {port} unreachable")

        if not success:
            final_resp = {
                "success": False,
                "status": "FAILED",
                "message": "Could not execute operation on active cluster leader.",
                "attempts": attempts
            }

        self.send_json_response(final_resp)

    def send_json_response(self, obj, status_code=200):
        body = json.dumps(obj).encode('utf-8')
        self.send_response(status_code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

def main():
    initial_port = int(sys.argv[1]) if len(sys.argv) > 1 else PORT
    socketserver.TCPServer.allow_reuse_address = True

    httpd = None
    selected_port = initial_port
    for p in range(initial_port, initial_port + 20):
        try:
            httpd = socketserver.TCPServer(("127.0.0.1", p), RaftGatewayHandler)
            selected_port = p
            break
        except OSError:
            continue

    if not httpd:
        print(f"[ERROR] Could not bind to port {initial_port} or any fallback port up to {initial_port + 19}.")
        sys.exit(1)

    print("==================================================")
    print("  Raft KV Store Web Gateway running at:")
    print(f"  --> http://localhost:{selected_port}")
    print("==================================================")
    
    import webbrowser
    import threading
    threading.Thread(target=lambda: webbrowser.open(f"http://localhost:{selected_port}"), daemon=True).start()

    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down gateway server.")



if __name__ == "__main__":
    main()

