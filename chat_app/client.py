"""Command-line WebSocket chat client."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from typing import Any, Dict, Iterable, Set

import colorama
import websockets

colorama.init(autoreset=True)

SERVER_URL = "ws://127.0.0.1:8765"
CLIENT_STATE: Dict[str, Any] = {"username": None, "users": set()}


def _format_message(message: Dict[str, Any]) -> str:
    timestamp = message.get("timestamp") or datetime.utcnow().isoformat(timespec="seconds")
    user = message.get("user", "anonymous")
    text = message.get("text", "")
    return f"[{timestamp}] {colorama.Fore.CYAN}{user}: {colorama.Style.RESET_ALL}{text}"


def _current_username(fallback: str) -> str:
    username = CLIENT_STATE.get("username")
    return username or fallback


def _set_online_users(users: Iterable[str]) -> None:
    CLIENT_STATE["users"] = set(users)


def _print_online_users() -> None:
    users: Set[str] = CLIENT_STATE.get("users", set())
    if not users:
        print(colorama.Fore.YELLOW + "No other users online yet." + colorama.Style.RESET_ALL)
        return
    print(colorama.Fore.YELLOW + "Online: " + ", ".join(sorted(users, key=str.casefold)) + colorama.Style.RESET_ALL)


async def _printer(websocket: websockets.WebSocketClientProtocol) -> None:
    async for raw in websocket:
        payload = json.loads(raw)
        msg_type = payload.get("type")
        if msg_type == "history":
            _print_history(payload.get("messages", []))
        elif msg_type == "message":
            print(_format_message(payload.get("data", {})))
        elif msg_type == "notification":
            data = payload.get("data", {})
            text = data.get("text", "")
            timestamp = data.get("timestamp", datetime.utcnow().isoformat(timespec="seconds"))
            print(colorama.Fore.MAGENTA + f"[{timestamp}] {text}" + colorama.Style.RESET_ALL)
        elif msg_type == "welcome":
            data = payload.get("data", {})
            CLIENT_STATE["username"] = data.get("username")
            _set_online_users(data.get("users", []))
            assigned = CLIENT_STATE["username"]
            if assigned:
                print(colorama.Fore.GREEN + f"You're now known as {assigned}" + colorama.Style.RESET_ALL)
            _print_online_users()
        elif msg_type == "presence":
            data = payload.get("data", {})
            _set_online_users(data.get("users", []))
            _print_online_users()
        elif msg_type == "private":
            data = payload.get("data", {})
            timestamp = data.get("timestamp", datetime.utcnow().isoformat(timespec="seconds"))
            sender = data.get("user", "unknown")
            target = data.get("target", "unknown")
            direction = "from" if CLIENT_STATE.get("username") == target else "to"
            peer = sender if direction == "from" else target
            print(
                colorama.Fore.LIGHTMAGENTA_EX
                + f"[{timestamp}] (private {direction} {peer}) {data.get('text', '')}"
                + colorama.Style.RESET_ALL
            )
        elif msg_type == "error":
            data = payload.get("data", {})
            text = data.get("text", "")
            print(colorama.Fore.RED + f"[error] {text}" + colorama.Style.RESET_ALL)


def _print_history(messages: Iterable[Dict[str, Any]]) -> None:
    print(colorama.Fore.YELLOW + "--- Last messages ---" + colorama.Style.RESET_ALL)
    for message in messages:
        print(_format_message(message))
    print(colorama.Fore.YELLOW + "--------------------" + colorama.Style.RESET_ALL)


async def _sender(websocket: websockets.WebSocketClientProtocol, username: str) -> None:
    loop = asyncio.get_running_loop()
    while True:
        text = await loop.run_in_executor(None, input, "> ")
        text = text.strip()
        if not text:
            continue
        lowered = text.lower()
        if lowered in {"/users", "/who"}:
            _print_online_users()
            continue
        if lowered in {"/help", "help"}:
            print("Commands: /users, /w <user> <msg>, regular text to chat.")
            continue
        if lowered.startswith("/w ") or lowered.startswith("/whisper "):
            parts = text.split(maxsplit=2)
            if len(parts) < 3:
                print(colorama.Fore.RED + "Usage: /w <username> <message>" + colorama.Style.RESET_ALL)
                continue
            _, target, message_body = parts
            payload = {
                "type": "private",
                "user": _current_username(username),
                "target": target,
                "text": message_body,
                "timestamp": datetime.utcnow().isoformat(timespec="seconds"),
            }
        else:
            payload = {
                "type": "message",
                "user": _current_username(username),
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
