import asyncio
import httpx
import websockets
import json

BASE_URL = "http://127.0.0.1:8001"
WS_URL = "ws://127.0.0.1:8001"

async def subscribe(topic: str):
    """Subscribes to a topic via WebSocket and prints messages."""
    uri = f"{WS_URL}/subscribe/{topic}"
    print(f"[Subscriber] Connecting to {uri}...")
    try:
        async with websockets.connect(uri) as websocket:
            print(f"[Subscriber] Connected to topic: {topic}")
            while True:
                response = await websocket.recv()
                msg = json.loads(response)
                print(f"[Subscriber] Received processed message: {msg['id']} -> Payload: {msg['payload']}")
    except asyncio.CancelledError:
        print("[Subscriber] Disconnecting...")

async def publish_and_mutate():
    """Publishes a message and mutates its priority before it's processed."""
    async with httpx.AsyncClient() as client:
        # 1. Flood the queue with low priority messages so workers are busy
        print(f"[Publisher] Flooding queue to make workers busy...")
        for i in range(5):
             time_waster = {"topic": "system.events", "payload": {"event": "filler", "id": i}, "priority": 2}
             await client.post(f"{BASE_URL}/messages", json=time_waster)
        
        # 2. Publish a normal priority message
        payload = {"topic": "system.events", "payload": {"event": "user_signup"}, "priority": 1}
        print(f"[Publisher] Publishing target message...")
        response = await client.post(f"{BASE_URL}/messages", json=payload)
        msg_id = response.json()["id"]
        print(f"[Publisher] Created Message ID: {msg_id}")
        
        # 3. Immediately patch the target message to HIGH priority (0)
        # Because the workers are busy with the flood, this message is still pending!
        print(f"[Publisher] Mutating message priority to HIGH (0)...")
        patch_payload = {"priority": 0, "payload": {"event": "user_signup", "mutated": True}}
        response = await client.patch(f"{BASE_URL}/messages/{msg_id}", json=patch_payload)
        print(f"[Publisher] Mutation response: {response.json()}")

async def run_example():
    print("--- Starting Example ---")
    
    # Start subscriber in background
    sub_task = asyncio.create_task(subscribe("system.events"))
    
    # Wait a moment for connection
    await asyncio.sleep(0.5)
    
    # Run publisher
    await publish_and_mutate()
    
    # Wait for the messages to be processed and received by subscriber
    await asyncio.sleep(15)
    
    sub_task.cancel()
    
if __name__ == "__main__":
    asyncio.run(run_example())
