"""可选的本地 TCP 前端：每行一个 JSON 对象的请求/响应 + 异步投递帧。

协议（UTF-8 JSON Lines）::

    客户端 -> 服务端: {"id": "<请求id>", "cmd": "<命令>", ...参数}
    服务端 -> 客户端: {"type":"response","id":...,"ok":true,"data":...}
    服务端 -> 客户端: {"type":"delivery", ...投递帧}  （路由器主动推送）

命令：connect / subscribe / update / unsubscribe / pause / resume /
ack / ack_loss / trace / status / publish。

线程模型：``ThreadingTCPServer`` 每连接一线程；路由器在任意线程里
派发帧时，:class:`LineWriter` 用锁保证同一 socket 的行不会交错。
"""

from __future__ import annotations

import json
import queue
import socket
import socketserver
import threading
from typing import Any

from .router import Router
from .transport import SendResult


class LineWriter:
    """线程安全的 JSONL 行写出器。"""

    def __init__(self, wfile: Any) -> None:
        self._wfile = wfile
        self._lock = threading.Lock()

    def write(self, obj: dict[str, Any]) -> None:
        line = json.dumps(obj, ensure_ascii=False, default=str) + "\n"
        data = line.encode("utf-8")
        with self._lock:
            self._wfile.write(data)
            self._wfile.flush()


class SocketTransport:
    """把路由器的 ``send`` 对接到一条 TCP 连接的 JSONL 写出器。"""

    def __init__(self, writer: LineWriter) -> None:
        self._writer = writer

    def send(self, conn_id: str, frame: dict[str, Any]) -> SendResult:
        try:
            self._writer.write(frame)  # frame["type"] == "delivery"
            return SendResult(ok=True)
        except (BrokenPipeError, ConnectionResetError, OSError) as exc:
            return SendResult(ok=False, error=f"socket write failed: {exc!r}")


class _ThreadingServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, addr: tuple[str, int], handler: type, router_server: "RouterServer"):
        super().__init__(addr, handler)
        self.router_server = router_server


class RouterHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:  # noqa: C901 - 协议分发直观优先
        server: RouterServer = self.server.router_server  # type: ignore[attr-defined]
        router = server.router
        writer = LineWriter(self.wfile)
        conn_id: str | None = None

        try:
            for raw in self.rfile:
                line = raw.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                try:
                    req = json.loads(line)
                except json.JSONDecodeError:
                    writer.write({"type": "response", "ok": False,
                                  "error": "invalid JSON line"})
                    continue
                req_id = req.get("id")
                cmd = req.get("cmd")
                try:
                    if cmd == "connect":
                        conn_id = str(req.get("conn_id") or server.next_conn_id())
                        transport = SocketTransport(writer)
                        router.connect(conn_id, transport=transport,
                                       start_seq=int(req.get("start_seq", 1)),
                                       replay=bool(req.get("replay", True)))
                        data = {"conn_id": conn_id, "tail": router.log.tail_seq()}
                    elif conn_id is None:
                        raise RuntimeError("请先发送 connect 命令")
                    elif cmd == "subscribe":
                        gs = router.add_group(conn_id, str(req["group"]), req["spec"])
                        data = {"group": gs.group_id, "rev": gs.current.rev,
                                "description": gs.current.description}
                    elif cmd == "update":
                        gs = router.update_group(conn_id, str(req["group"]), req["spec"])
                        data = {"group": gs.group_id, "rev": gs.current.rev,
                                "description": gs.current.description}
                    elif cmd == "unsubscribe":
                        router.remove_group(conn_id, str(req["group"]))
                        data = {"group": req["group"], "active": False}
                    elif cmd == "pause":
                        router.pause(conn_id)
                        data = {"state": "paused"}
                    elif cmd == "resume":
                        report = router.resume(conn_id)
                        data = report.to_dict()
                    elif cmd == "ack":
                        rec, duplicate = router.handle_ack(
                            conn_id,
                            delivery_id=req.get("delivery_id"),
                            seq=req.get("seq"),
                            ack_id=req.get("ack_id"),
                        )
                        data = {"delivery_id": rec.delivery_id,
                                "status": rec.status.value, "duplicate": duplicate}
                    elif cmd == "ack_loss":
                        loss = router.record_ack_loss(
                            conn_id,
                            delivery_id=req.get("delivery_id"),
                            seq=req.get("seq"),
                            reason=str(req.get("reason", "scripted ack loss")),
                        )
                        data = {"recorded": True, "at": loss.at}
                    elif cmd == "trace":
                        data = router.trace(conn_id, int(req["seq"])).to_dict()
                    elif cmd == "status":
                        conn = router._get(conn_id)
                        data = {
                            "conn_id": conn_id,
                            "state": conn.state,
                            "scan_pos": conn.scan_pos,
                            "groups": {g: {"active": gs.active,
                                           "revs": [v.rev for v in gs.versions]}
                                       for g, gs in conn.groups.items()},
                            "deliveries": [d.to_dict() for d in router.list_deliveries(conn_id)],
                        }
                    elif cmd == "publish":
                        msg = router.publish(
                            str(req.get("topic", "tick")),
                            fields=req.get("fields") or {},
                            payload=req.get("payload"),
                        )
                        data = {"seq": msg.seq, "topic": msg.topic}
                    elif cmd == "ping":
                        data = {"pong": True}
                    else:
                        raise ValueError(f"unknown cmd: {cmd!r}")
                    writer.write({"type": "response", "id": req_id, "ok": True, "data": data})
                except Exception as exc:  # 协议错误不断连
                    writer.write({"type": "response", "id": req_id, "ok": False,
                                  "error": f"{type(exc).__name__}: {exc}"})
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            if conn_id is not None and conn_id in router.connections:
                router.close(conn_id)


class RouterServer:
    """后台线程运行的本地 JSONL TCP 路由器。"""

    def __init__(self, host: str = "127.0.0.1", port: int = 0,
                 router: Router | None = None) -> None:
        self.router = router or Router()
        self._counter = 0
        self._counter_lock = threading.Lock()
        self._httpd = _ThreadingServer((host, port), RouterHandler, self)
        self.host, self.port = self._httpd.server_address[0], self._httpd.server_address[1]
        self._thread = threading.Thread(target=self._httpd.serve_forever,
                                        name="subrouter-tcp", daemon=True)

    def next_conn_id(self) -> str:
        with self._counter_lock:
            self._counter += 1
            return f"tcp-{self._counter}"

    def start(self) -> "RouterServer":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=3)

    def serve_forever(self) -> None:
        self._httpd.serve_forever()

    def __enter__(self) -> "RouterServer":
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()


class JsonLineClient:
    """测试/脚本用的 JSONL 客户端：后台读线程分离响应与异步投递帧。"""

    def __init__(self, host: str, port: int, *, timeout: float = 5.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(None)
        self._frames: queue.Queue[dict[str, Any]] = queue.Queue()
        self._pending: dict[str, queue.Queue[dict[str, Any]]] = {}
        self._pending_lock = threading.Lock()
        self._id = 0
        self._closed = False
        self._reader = threading.Thread(target=self._read_loop, name="jsonl-reader",
                                        daemon=True)
        self._reader.start()

    def _read_loop(self) -> None:
        try:
            with self.sock.makefile("rb") as fh:
                for raw in fh:
                    line = raw.strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line.decode("utf-8"))
                    except json.JSONDecodeError:
                        continue
                    if obj.get("type") == "delivery":
                        self._frames.put(obj)
                    else:
                        rid = obj.get("id")
                        with self._pending_lock:
                            q = self._pending.get(rid) if rid is not None else None
                        if q is not None:
                            q.put(obj)
                        else:
                            self._frames.put(obj)
        except OSError:
            pass

    def call(self, cmd: str, *, timeout: float = 5.0, **payload: Any) -> dict[str, Any]:
        self._id += 1
        rid = f"req-{self._id}"
        q: queue.Queue[dict[str, Any]] = queue.Queue()
        with self._pending_lock:
            self._pending[rid] = q
        req = {"id": rid, "cmd": cmd, **payload}
        try:
            self.sock.sendall((json.dumps(req, ensure_ascii=False, default=str) + "\n")
                              .encode("utf-8"))
            resp = q.get(timeout=timeout)
        except queue.Empty as exc:
            raise TimeoutError(f"no response for {cmd}") from exc
        finally:
            with self._pending_lock:
                self._pending.pop(rid, None)
        if not resp.get("ok"):
            raise RuntimeError(f"{cmd} failed: {resp.get('error')}")
        return resp.get("data") or {}

    def next_frame(self, timeout: float = 5.0) -> dict[str, Any]:
        return self._frames.get(timeout=timeout)

    def drain_frames(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        while True:
            try:
                out.append(self._frames.get_nowait())
            except queue.Empty:
                return out

    def close(self) -> None:
        self._closed = True
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self) -> "JsonLineClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
