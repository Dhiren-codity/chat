"""Asynchronous WebSocket chat server."""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Deque, Dict, Optional, Set

import websockets
from websockets.server import WebSocketServerProtocol

LOGGER = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s: %(message)s")


@dataclass(slots=True)
class ChatMessage:
    """Structure for serialized messages."""

    user: str
    text: str
    timestamp: str

    @classmethod
    def from_wire(cls, payload: Dict[str, str]) -> "ChatMessage":
        return cls(
            user=payload.get("user", "anonymous"),
            text=payload.get("text", ""),
            timestamp=payload.get("timestamp")
            or datetime.utcnow().isoformat(timespec="seconds"),
        )


class ChatServer:
    """Minimal broadcast chat server with join/leave notifications."""

    def __init__(self, host: str = "127.0.0.1", port: int = 8765, history_limit: int = 50) -> None:
        self.host = host
        self.port = port
        self._history: Deque[ChatMessage] = deque(maxlen=history_limit)
        self._clients: Set[WebSocketServerProtocol] = set()
        self._users: Dict[WebSocketServerProtocol, str] = {}
        self._server: Optional[websockets.server.Serve] = None

    async def _register(self, websocket: WebSocketServerProtocol) -> None:
        LOGGER.info("Client %s connected", websocket.remote_address)
        self._clients.add(websocket)
        await self._send_history(websocket)

    async def _unregister(self, websocket: WebSocketServerProtocol) -> None:
        self._clients.discard(websocket)
        username = self._users.pop(websocket, None)
        LOGGER.info("Client %s disconnected", websocket.remote_address)
        if username:
            await self._broadcast(self._notification_payload(f"{username} left the chat"))

    async def _send_history(self, websocket: WebSocketServerProtocol) -> None:
        if not self._history:
            return
        payload = json.dumps({"type": "history", "messages": [asdict(msg) for msg in self._history]})
        await websocket.send(payload)

    async def _broadcast(self, payload: str, sender: Optional[WebSocketServerProtocol] = None) -> None:
        dead_clients = []
        for client in self._clients:
            if client.closed:
                dead_clients.append(client)
                continue
            try:
                await client.send(payload)
            except websockets.ConnectionClosed:
                dead_clients.append(client)
        for client in dead_clients:
            self._clients.discard(client)

    @staticmethod
    def _notification_payload(message: str) -> str:
        return json.dumps(
            {
                "type": "notification",
                "data": {
                    "text": message,
                    "timestamp": datetime.utcnow().isoformat(timespec="seconds"),
                },
            }
        )

    async def _handle(self, websocket: WebSocketServerProtocol) -> None:
        await self._register(websocket)
        try:
            async for raw_message in websocket:
                try:
                    data = json.loads(raw_message)
                except json.JSONDecodeError:
                    LOGGER.warning("Discarding invalid payload: %s", raw_message)
                    continue
                msg_type = data.get("type")
                if msg_type == "join":
                    username = data.get("user", "anonymous")
                    self._users[websocket] = username
                    await self._broadcast(self._notification_payload(f"{username} joined the chat"))
                    continue
                if msg_type == "message":
                    message = ChatMessage.from_wire(
                        {
                            "user": self._users.get(websocket, data.get("user", "anonymous")),
                            "text": data.get("text", ""),
                            "timestamp": data.get("timestamp"),
                        }
                    )
                    self._history.append(message)
                    payload = json.dumps({"type": "message", "data": asdict(message)})
                    await self._broadcast(payload, sender=None)
        except websockets.ConnectionClosedOK:
            pass
        finally:
            await self._unregister(websocket)

    async def start(self) -> None:
        LOGGER.info("Starting chat server on %s:%s", self.host, self.port)
        self._server = await websockets.serve(self._handle, self.host, self.port)

    async def stop(self) -> None:
        LOGGER.info("Stopping chat server")
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        await asyncio.gather(*(client.close() for client in self._clients), return_exceptions=True)
        self._clients.clear()


async def _main() -> None:
    server = ChatServer()

    stop_event = asyncio.Event()

    def _handle_signal(*_: object) -> None:
        LOGGER.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal)

    await server.start()
    await stop_event.wait()
    await server.stop()


if __name__ == "__main__":
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        pass
