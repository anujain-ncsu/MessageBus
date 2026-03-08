import asyncio
import pytest
from models import CreateMessageRequest, UpdateMessageRequest, Priority, MessageStatus
from bus import MessageBroker, broker
from processor import WorkerPool, DelayProcessor

@pytest.fixture
def test_broker():
    """Provides a fresh broker for each test."""
    test_broker = MessageBroker()
    return test_broker

@pytest.mark.asyncio
async def test_publish_message(test_broker):
    req = CreateMessageRequest(topic="test.topic", payload={"data": "test"}, priority=Priority.NORMAL)
    msg = await test_broker.publish(req)
    
    assert msg.topic == "test.topic"
    assert msg.priority == Priority.NORMAL
    assert msg.status == MessageStatus.PENDING
    assert msg.id in test_broker.pending_messages

@pytest.mark.asyncio
async def test_update_message_payload(test_broker):
    req = CreateMessageRequest(topic="test.topic", payload={"data": "test"})
    msg = await test_broker.publish(req)
    
    update_req = UpdateMessageRequest(payload={"data": "patched"})
    updated_msg = test_broker.update_message(msg.id, update_req)
    
    assert updated_msg is not None
    assert updated_msg.payload == {"data": "patched"}
    assert updated_msg.priority == Priority.NORMAL

@pytest.mark.asyncio
async def test_update_message_priority(test_broker):
    req = CreateMessageRequest(topic="test.topic", payload={"data": "test"}, priority=Priority.NORMAL)
    msg = await test_broker.publish(req)
    
    update_req = UpdateMessageRequest(priority=Priority.HIGH)
    updated_msg = test_broker.update_message(msg.id, update_req)
    
    assert updated_msg is not None
    assert updated_msg.priority == Priority.HIGH
    
    # Check that a new item was pushed to the queue
    assert test_broker.processing_queue.qsize() == 2

@pytest.mark.asyncio
async def test_worker_pool_lazy_deletion(test_broker):
    # Setup test pool pointing to test broker
    pool = WorkerPool(num_workers=1)
    
    # Manually monkey patch the global broker for the pool temporarily in tests
    # Wait, the pool uses `from bus import broker` directly.
    # We should override it or mock it. For testing, it's easier to use the global.
    global broker
    
    req = CreateMessageRequest(topic="test.topic", payload={"data": "test"}, priority=Priority.LOW)
    msg = await broker.publish(req)
    
    # Mutate priority to exactly HIGH before processing
    update_req = UpdateMessageRequest(priority=Priority.HIGH)
    broker.update_message(msg.id, update_req)
    
    # Start pool to process
    await pool.start()
    
    # Wait for processing to drain queue
    while broker.processing_queue.qsize() > 0:
        await asyncio.sleep(0.1)
        
    await pool.stop()
    
    # Assert
    assert msg.id not in broker.pending_messages
    assert msg.id in broker.archived_messages
    assert broker.archived_messages[msg.id].status == MessageStatus.COMPLETED
    assert broker.archived_messages[msg.id].priority == Priority.HIGH
