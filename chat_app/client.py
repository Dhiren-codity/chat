"""Command-line WebSocket chat client."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from typing import Any, Dict, Iterable

import colorama
import websockets

colorama.init(autoreset=True)

SERVER_URL = "ws://127.0.0.1:8765"


def _format_message(message: Dict[str, Any]) -> str:
    timestamp = message.get("timestamp") or datetime.utcnow().isoformat(timespec="seconds")
    user = message.get("user", "anonymous")
    text = message.get("text", "")
    return f"[{timestamp}] {colorama.Fore.CYAN}{user}: {colorama.Style.RESET_ALL}{text}"


async def _printer(websocket: websockets.WebSocketClientProtocol) -> None:
    async for raw in websocket:
        payload = json.loads(raw)
        if payload.get("type") == "history":
            _print_history(payload.get("messages", []))
        elif payload.get("type") == "message":
            print(_format_message(payload.get("data", {})))
        elif payload.get("type") == "notification":
            data = payload.get("data", {})
            text = data.get("text", "")
            timestamp = data.get("timestamp", datetime.utcnow().isoformat(timespec="seconds"))
            print(colorama.Fore.MAGENTA + f"[{timestamp}] {text}" + colorama.Style.RESET_ALL)


def _print_history(messages: Iterable[Dict[str, Any]]) -> None:
    print(colorama.Fore.YELLOW + "--- Last messages ---" + colorama.Style.RESET_ALL)
    for message in messages:
        print(_format_message(message))
    print(colorama.Fore.YELLOW + "--------------------" + colorama.Style.RESET_ALL)


async def _sender(websocket: websockets.WebSocketClientProtocol, username: str) -> None:
    loop = asyncio.get_running_loop()
    while True:
        text = await loop.run_in_executor(None, input, "> ")
        if not text:
            continue
        payload = {
            "type": "message",
            "user": username,
            "text": text,
            "timestamp": datetime.utcnow().isoformat(timespec="seconds"),
        }
        await websocket.send(json.dumps(payload))


async def run_client(username: str, url: str = SERVER_URL) -> None:
    async with websockets.connect(url) as websocket:
        print(colorama.Fore.GREEN + f"Connected to {url} as {username}" + colorama.Style.RESET_ALL)
        await websocket.send(
            json.dumps(
                {
                    "type": "join",
                    "user": username,
                    "timestamp": datetime.utcnow().isoformat(timespec="seconds"),
                }
            )
        )
        await asyncio.gather(_printer(websocket), _sender(websocket, username))


if __name__ == "__main__":
    username_input = input("Choose a username: ").strip() or "anonymous"
    try:
        asyncio.run(run_client(username_input))
    except KeyboardInterrupt:
        pass
