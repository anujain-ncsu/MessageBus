from typing import Any, Dict, Optional
from pydantic import BaseModel, Field
from enum import IntEnum
import uuid
import time

class Priority(IntEnum):
    HIGH = 0
    NORMAL = 1
    LOW = 2

class MessageStatus(IntEnum):
    PENDING = 0
    PROCESSING = 1
    COMPLETED = 2
    FAILED = 3

class Message(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    topic: str
    payload: Dict[str, Any]
    priority: int = Priority.NORMAL.value
    status: int = MessageStatus.PENDING.value
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)

class CreateMessageRequest(BaseModel):
    topic: str
    payload: Dict[str, Any]
    priority: int = Priority.NORMAL.value

class UpdateMessageRequest(BaseModel):
    payload: Optional[Dict[str, Any]] = None
    priority: Optional[int] = None
