import asyncio
from contextlib import asynccontextmanager
import json
from fastapi import FastAPI
import logging
import uvicorn
from pydantic import BaseModel
import uuid
from redis import asyncio as  aioredis
import aio_pika
import os

logger = logging.getLogger("uvicorn")

QUEUE_OUT = "queue_1"

# Connection strings
redis_host = os.getenv("REDIS_HOST", "localhost")
rmq_host = os.getenv("RABBITMQ_HOST", "localhost")
redis_url = f"redis://{redis_host}:6379"
rmq_url = f"amqp://admin:password123@{rmq_host}:5672/"


async def wait_for_completion_async(request_id: str, app: FastAPI):
    channel_name = f"completed:{request_id}" # Standardised with workers of the final stage of the pipeline
    
    # Create a pubsub object
    async with app.state.redis.pubsub() as pubsub:
        # 1. Subscribe to the channel
        await pubsub.subscribe(channel_name)
        logger.info(f"[*] Listening for completion on {channel_name}")

        # 2. Loop through the messages (this is a non-blocking stream)
        async for message in pubsub.listen():
            # Redis sends a 'subscribe' confirmation first, ignore it
            if message["type"] == "message":
                data = message["data"].decode("utf-8")
                if data == "DONE":
                    logger.info(f"[!] Received DONE signal for {request_id}")
                    # Unsubscribe and exit the function
                    await pubsub.unsubscribe(channel_name)
                    return True

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: 

    # Connect to Redis
    app.state.redis = await aioredis.from_url(redis_url)

    #Save rabbitmq connection and channel
    app.state.rabbitmq_connection = await aio_pika.connect_robust(rmq_url)
    app.state.rmq_channel = await app.state.rabbitmq_connection.channel()

    # Create output queue
    logger.info(f"[*] Declaring queue {QUEUE_OUT}...")
    await app.state.rmq_channel.declare_queue(QUEUE_OUT)
    
    yield  # The application runs while this is suspended
    
    # Shutdown: Clean up resources
    await app.state.redis.close()
    await app.state.rabbitmq_connection.close()

# Initialize the FastAPI appj
app = FastAPI(
    title="Service One API",
    description="A boilerplate FastAPI server",
    version="1.0.0",
    lifespan=lifespan
)

@app.get("/")
async def root():
    """
    A simple Hello World endpoint.
    """
    return {"message": "Hello, World! Service One", "status": "online"}

class Request(BaseModel):
    """
    A sample data model for demonstration.
    """
    name: str
    description: str = None

@app.post("/one")
async def read_item(Request: Request):
    """
    Entrypoint for the pipeline
    """
    # 1. Generate Unique ID
    request_id = str(uuid.uuid4())
    
    # 2. Initialize Redis object tied with request;sm uuid, semaphore initialised with value of 1
    await app.state.redis.set(request_id, 1)

    # number or requests being sent to the next stage
    requests_to_send = 8
    await app.state.redis.incrby(request_id, requests_to_send)

    # 3. Push to RabbitMQ (Queue 1)
    
    message_body = json.dumps({"id": request_id, "payload": Request.description})
    
    i = 0
    while i < requests_to_send:
        await app.state.rmq_channel.default_exchange.publish(
            aio_pika.Message(body=message_body.encode()),
            routing_key=QUEUE_OUT
        )   
        i += 1
    await app.state.redis.decr(request_id)

    logger.info(f"[x] Service 1 finished: {request_id}")
    
    # create a background task to wait for completion
    asyncio.create_task(wait_for_completion_async(request_id, app))
    
    return {"status": "completed!", "id": request_id}



# This block allows you to run the server by executing: python main.py, for development purposes. In production, you would typically use a command like: uvicorn main:app --host
if __name__ == "__main__":
    uvicorn.run(
        "main:app", 
        host="0.0.0.0", 
        port=8001, 
        reload=True  # Auto-restarts server when code changes
    )