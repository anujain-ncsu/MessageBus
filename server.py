from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from typing import Dict, Any
import asyncio
import json
import logging

from models import Message, CreateMessageRequest, UpdateMessageRequest, MessageStatus
from bus import broker
from processor import pool

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Message Bus API")

@app.on_event("startup")
async def startup_event():
    await pool.start()

@app.on_event("shutdown")
async def shutdown_event():
    await pool.stop()

@app.post("/messages", response_model=Message)
async def publish_message(request: CreateMessageRequest):
    """Publish a new message to a topic."""
    message = await broker.publish(request)
    return message

@app.patch("/messages/{message_id}", response_model=Message)
async def update_message(message_id: str, request: UpdateMessageRequest):
    """Update a pending message's payload or priority."""
    message = broker.update_message(message_id, request)
    if not message:
        raise HTTPException(status_code=404, detail="Message not found or already processed")
    return message

@app.get("/messages/{message_id}", response_model=Message)
async def get_message(message_id: str):
    """Get the current status of a message."""
    # Check pending first
    if message_id in broker.pending_messages:
        return broker.pending_messages[message_id]
        
    # Check archived
    if message_id in broker.archived_messages:
        return broker.archived_messages[message_id]
        
    raise HTTPException(status_code=404, detail="Message not found")

@app.websocket("/subscribe/{topic}")
async def websocket_subscriber(websocket: WebSocket, topic: str):
    """Subscribe to a topic and receive messages in real-time."""
    await websocket.accept()
    queue = broker.subscribe(topic)
    
    try:
        while True:
            # Wait for a processed message to arrive on this subscriber's queue
            message = await queue.get()
            await websocket.send_text(message.json())
            queue.task_done()
    except WebSocketDisconnect:
        logger.info(f"Client disconnected from topic {topic}")
    finally:
        broker.unsubscribe(topic, queue)
