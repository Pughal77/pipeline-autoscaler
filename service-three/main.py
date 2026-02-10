from contextlib import asynccontextmanager
import json
import os
from fastapi import FastAPI
import uvicorn
from pydantic import BaseModel
from redis import asyncio as  aioredis
import asyncio
import aio_pika

# --- LOGIC CONFIG ---
QUEUE_IN = "queue_2"

# Connection strings
redis_host = os.getenv("REDIS_HOST", "localhost")
rmq_host = os.getenv("RABBITMQ_HOST", "localhost")
redis_url = f"redis://{redis_host}:6379"
rmq_url = f"amqp://guest:guest@{rmq_host}:5672/"

async def process_message(message: aio_pika.IncomingMessage, app: FastAPI):
    async with message.process():
        data = json.loads(message.body)
        request_id = data['id']
        
        # 1. Start Work: Increment Atomic Semaphore
        
        print(f"[*] Service 3 started: {request_id}")
        
        # 2. Finish Work: Decrement Atomic Semaphore
        # Redis says: "Service 3 is done"
        
        val = await app.state.redis.decr(request_id)
        print(val)
        if val == 0:
            print(f"[!] All services completed for request ID: {request_id}")
            # We use the request_id as the channel name so the 
            # specific requester knows it's for them.
            channel_name = f"completed:{request_id}"
            await app.state.redis.publish(channel_name, "DONE")
            print(f"[!] Notification sent on {channel_name}")
        

        print(f"[x] Service 3 finished: {request_id}")

async def run_consumer(app: FastAPI):
    connection = await aio_pika.connect_robust(rmq_url)
    channel = await connection.channel()
    queue = await channel.declare_queue(QUEUE_IN)
    
    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            await process_message(message, app)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: Connect to Redis on custom port 
    app.state.redis = await aioredis.from_url(redis_url, decode_responses=True)
    
    # Start the RabbitMQ consumer as a background task
    task = asyncio.create_task(run_consumer(app))
    yield
    # Shutdown: Clean up
    task.cancel()
    await app.state.redis.close()

# Initialize the FastAPI app
app = FastAPI(
    title="Service Three API",
    description="A boilerplate FastAPI server",
    version="1.0.0",
    lifespan=lifespan
)

class Request(BaseModel):
    """
    A sample data model for demonstration.
    """
    id: int
    name: str
    description: str = None

@app.get("/")
async def root():
    """
    A simple Hello World endpoint.
    """
    return {"message": "Hello, World! Service Three", "status": "online"}

@app.get("/three")
async def read_item(Request: Request):
    """
    An example endpoint with path and query parameters.
    """
    return {"item_id": Request.id, "name": Request.name, "description": Request.description}



@app.get("/health")
async def health():
    return {"status": "ok", "service": "Worker-Service-3"}


# This block allows you to run the server by executing: python main.py
if __name__ == "__main__":
    uvicorn.run(
        "main:app", 
        host="127.0.0.1", 
        port=8003, 
        reload=True  # Auto-restarts server when code changes
    )