# Python Chat Application

A minimal asynchronous chat application built with `websockets`. It includes a broadcast server and a command-line client.

## Requirements

- Python 3.10+
- Pip

Install dependencies:

```bash
pip install -r requirements.txt
```

## Running the server

```bash
python -m chat_app.server
```

## Running the client

In a separate terminal:

```bash
python -m chat_app.client
```

Enter messages to chat with all connected clients.

## Project structure

- `chat_app/server.py` – WebSocket server.
- `chat_app/client.py` – Terminal client.
- `requirements.txt` – Python dependencies.

## Next steps

- Add notifications for user join/leave events.
- Package application for distribution.
