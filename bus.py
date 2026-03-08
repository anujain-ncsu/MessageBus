import asyncio
import uuid
import time
from typing import Dict, List, Optional, Any, Callable, Tuple
import logging

from models import Message, MessageStatus, Priority, CreateMessageRequest, UpdateMessageRequest

logger = logging.getLogger(__name__)

class MessageBroker:
    def __init__(self):
        # The central queue where all incoming messages land to wait for processing
        # Queue item format: (priority, message_id)
        self.processing_queue: asyncio.PriorityQueue[Tuple[int, str]] = asyncio.PriorityQueue()
        
        # Central store of all pending messages. Used for mutations via PATCH endpoints.
        self.pending_messages: Dict[str, Message] = {}
        
        # Stores final processed messages or transient messages. In a real system this might be a DB.
        self.archived_messages: Dict[str, Message] = {}

        # Topic subscriptions: topic_name -> list of subscriber queues
        self.topic_subscribers: Dict[str, List[asyncio.Queue[Message]]] = {}

    async def publish(self, request: CreateMessageRequest) -> Message:
        """Publishes a new message to the broker for processing."""
        msg_id = str(uuid.uuid4())
        message = Message(
            id=msg_id,
            topic=request.topic,
            payload=request.payload,
            priority=request.priority,
            status=MessageStatus.PENDING.value
        )
        
        # Store securely in pending messages
        self.pending_messages[msg_id] = message
        
        # Put into processing queue
        await self.processing_queue.put((message.priority, msg_id))
        logger.info(f"Published message {msg_id} to topic '{message.topic}' with priority {message.priority}")
        
        return message

    def update_message(self, message_id: str, request: UpdateMessageRequest) -> Optional[Message]:
        """
        Updates a pending message payload or priority.
        If the priority changes, we insert a new item into the priority queue (lazy deletion).
        """
        message = self.pending_messages.get(message_id)
        if not message:
            return None # Not found or already processed
            
        priority_changed = False
        
        if request.payload is not None:
            message.payload.update(request.payload)
            
        if request.priority is not None and request.priority != message.priority:
            message.priority = request.priority
            priority_changed = True
            
        message.updated_at = time.time()
        
        if priority_changed:
            # Re-insert with new priority. The old tuple will be ignored by workers (lazy deletion)
            self.processing_queue.put_nowait((message.priority, message_id))
            logger.info(f"Message {message_id} priority changed to {message.priority}")
            
        return message

    def subscribe(self, topic: str) -> asyncio.Queue:
        """Creates a subscription to a specific topic and returns a reading queue."""
        if topic not in self.topic_subscribers:
            self.topic_subscribers[topic] = []
            
        queue: asyncio.Queue = asyncio.Queue()
        self.topic_subscribers[topic].append(queue)
        logger.info(f"Added subscription to topic '{topic}'")
        return queue
        
    def unsubscribe(self, topic: str, queue: asyncio.Queue):
        """Removes a topic subscription queue."""
        if topic in self.topic_subscribers and queue in self.topic_subscribers[topic]:
            self.topic_subscribers[topic].remove(queue)
            
    async def route_processed_message(self, message: Message):
        """Routes a finished message to all interested subscribers."""
        message.status = MessageStatus.COMPLETED.value
        self.archived_messages[message.id] = message
        
        if message.topic in self.topic_subscribers:
            for sub_queue in self.topic_subscribers[message.topic]:
                await sub_queue.put(message)
        logger.info(f"Routed processed message {message.id} to {len(self.topic_subscribers.get(message.topic, []))} subscribers")

# Singleton instance for the application
broker = MessageBroker()
