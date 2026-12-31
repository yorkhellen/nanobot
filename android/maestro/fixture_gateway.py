import argparse
import json
import os
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread


SMOKE_PROMPT = "Maestro smoke ping"
SMOKE_PASSWORD = "maestro-smoke-only"


class SmokeModel(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        if self.path != "/v1/chat/completions":
            self.send_error(404)
            return

        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        received = any(
            message["role"] == "user" and SMOKE_PROMPT in json.dumps(message.get("content"))
            for message in request["messages"]
        )
        parts = ("Maestro smoke", " reply") if received else ("Fixture did not receive the smoke prompt.",)
        envelope = {"id": "smoke-completion", "created": 1, "model": request["model"]}
        self.send_response(200)
        if request.get("stream"):
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for part in (*parts, None):
                choice = {
                    "index": 0,
                    "delta": {"content": part} if part is not None else {},
                    "finish_reason": "stop" if part is None else None,
                }
                chunk = {**envelope, "object": "chat.completion.chunk", "choices": [choice]}
                self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                self.wfile.flush()
            self.wfile.write(b"data: [DONE]\n\n")
        else:
            choice = {
                "index": 0,
                "message": {"role": "assistant", "content": "".join(parts)},
                "finish_reason": "stop",
            }
            payload = json.dumps({**envelope, "object": "chat.completion", "choices": [choice]}).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run an isolated gateway with a local model for Android smoke tests.")
    parser.add_argument("--port", type=int, default=18876, help="WebUI port; the gateway health port is the next port")
    args = parser.parse_args()
    if not 1024 <= args.port < 65535:
        parser.error("--port must be between 1024 and 65534")

    with TemporaryDirectory(prefix="nanobot-maestro-") as directory:
        with ThreadingHTTPServer(("127.0.0.1", 0), SmokeModel) as model:
            worker = Thread(target=model.serve_forever, daemon=True)
            worker.start()
            home = Path(directory)
            config = {
                "agents": {"defaults": {"provider": "custom", "model": "smoke-model", "langfuseEnabled": False}},
                "providers": {
                    "custom": {"apiBase": f"http://127.0.0.1:{model.server_port}/v1", "apiKey": "test-only"},
                },
                "gateway": {"host": "127.0.0.1", "port": args.port + 1},
                "channels": {
                    "websocket": {
                        "enabled": True,
                        "host": "127.0.0.1",
                        "port": args.port,
                        "tokenIssuePath": "/token",
                        "tokenIssueSecret": SMOKE_PASSWORD,
                        "websocketRequiresToken": True,
                    },
                },
            }
            (home / "config.json").write_text(json.dumps(config), encoding="utf-8")
            try:
                return subprocess.call(
                    [sys.executable, "-m", "nanobot", "--home", directory, "gateway", "--foreground"],
                    env={**os.environ, "NANOBOT_SKIP_WEBUI_BUILD": "1"},
                )
            except KeyboardInterrupt:
                return 130
            finally:
                model.shutdown()
                worker.join()


if __name__ == "__main__":
    raise SystemExit(main())
