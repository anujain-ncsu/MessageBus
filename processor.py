import asyncio
import logging
from typing import List, Callable, Awaitable
from abc import ABC, abstractmethod

from models import Message, MessageStatus
from bus import broker

logger = logging.getLogger(__name__)

class MessageProcessor(ABC):
    """Abstract base class for middleware processors."""
    @abstractmethod
    async def process(self, message: Message) -> Message:
        pass

class LogProcessor(MessageProcessor):
    """A simple processor that logs message content."""
    async def process(self, message: Message) -> Message:
        logger.info(f"[LogProcessor] Processing msg {message.id} | Topic: {message.topic} | Priority: {message.priority} | Payload: {message.payload}")
        return message

class DelayProcessor(MessageProcessor):
    """A processor that simulates expensive work with asyncio.sleep."""
    def __init__(self, delay_seconds: float = 2.0):
        self.delay_seconds = delay_seconds

    async def process(self, message: Message) -> Message:
        logger.info(f"[DelayProcessor] Simulating {self.delay_seconds}s work for msg {message.id}...")
        await asyncio.sleep(self.delay_seconds)
        return message


class WorkerPool:
    def __init__(self, num_workers: int = 3):
        self.num_workers = num_workers
        self.processors: List[MessageProcessor] = []
        self._workers: List[asyncio.Task] = []
        self._running = False

    def add_processor(self, processor: MessageProcessor):
        self.processors.append(processor)

    async def start(self):
        self._running = True
        logger.info(f"Starting WorkerPool with {self.num_workers} workers...")
        for i in range(self.num_workers):
            task = asyncio.create_task(self._worker_loop(i))
            self._workers.append(task)

    async def stop(self):
        self._running = False
        for task in self._workers:
            task.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)
        logger.info("WorkerPool stopped.")

    async def _worker_loop(self, worker_id: int):
        logger.info(f"Worker {worker_id} started.")
        while self._running:
            try:
                # 1. Fetch from PriorityQueue. This blocks until an item is available.
                queued_priority, msg_id = await broker.processing_queue.get()
                
                # 2. Lazy Deletion Check: Retrieve the actual current state of the message
                message = broker.pending_messages.get(msg_id)
                
                # If message is missing entirely, it was processed or discarded
                if not message:
                    broker.processing_queue.task_done()
                    continue
                    
                # If the priority in the queue doesn't match the current priority in pending_messages,
                # this is an obsolete queue entry created before a PATCH update. Ignore it.
                if queued_priority != message.priority:
                    logger.debug(f"Worker {worker_id} ignoring obsolete queue entry for msg {msg_id} (queued p:{queued_priority}, actual p:{message.priority})")
                    broker.processing_queue.task_done()
                    continue

                # 3. We have the valid, up-to-date message. Remove it from pending to prevent re-processing.
                del broker.pending_messages[msg_id]
                
                # Update status
                message.status = MessageStatus.PROCESSING.value
                logger.info(f"Worker {worker_id} picked up msg {msg_id} (topic: {message.topic}, priority: {message.priority})")

                # 4. Run through the middleware pipeline
                for processor in self.processors:
                    message = await processor.process(message)

                # 5. Route to subscribers
                await broker.route_processed_message(message)
                
                broker.processing_queue.task_done()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Worker {worker_id} encountered an error: {e}")
                # In a real system, you'd route this to a Dead Letter Queue or retry
                if 'msg_id' in locals() and msg_id in broker.pending_messages:
                     broker.pending_messages[msg_id].status = MessageStatus.FAILED.value
                if 'msg_id' in locals():
                     broker.processing_queue.task_done()

# Create default pool instance
pool = WorkerPool(num_workers=3)
# Setup pipeline
pool.add_processor(LogProcessor())
pool.add_processor(DelayProcessor(delay_seconds=2.0)) # Simulate slow processing to allow manual mutation
