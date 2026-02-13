from contextlib import asynccontextmanager
import json
import os
from fastapi import FastAPI
import logging
import uvicorn
from redis import asyncio as  aioredis
import asyncio
import aio_pika

logger = logging.getLogger("uvicorn")

# --- LOGIC CONFIG ---
QUEUE_IN = "queue_1"
QUEUE_OUT = "queue_2"

# Connection strings
redis_host = os.getenv("REDIS_HOST", "localhost")
rmq_host = os.getenv("RABBITMQ_HOST", "localhost")
redis_url = f"redis://{redis_host}:6379"
rmq_url = f"amqp://admin:password123@{rmq_host}:5672/"

async def process_message(message: aio_pika.IncomingMessage, app: FastAPI, channel: aio_pika.Channel):
    async with message.process():
        logger.info(f"[*] Received message in Service 2")
        data = json.loads(message.body)
        request_id = data['id']
        
        # simulate work by sleeping for a few seconds
        await asyncio.sleep(2)


        # how many is being sent to the next stage
        requests_to_send = 9
        await app.state.redis.incrby(request_id, requests_to_send)
        
        logger.info(f"[*] Service 2 started: {request_id}")


        
        i = 0
        while i < requests_to_send:
            await channel.default_exchange.publish(
                aio_pika.Message(body=message.body),
                routing_key=QUEUE_OUT
            )
            i += 1
        
        await app.state.redis.decr(request_id)
        logger.info(f"[x] Service 2 finished: {request_id}")

async def run_consumer(app: FastAPI):
    logger.info("[*] Starting Service 2 consumer...")

    # Set up RabbitMQ channel
    
    channel = await app.state.rabbitmq_connection.channel()

    await channel.set_qos(prefetch_count=10)

    # declare in-queue and out-queue
    queue_in = await channel.declare_queue(QUEUE_IN)
    await channel.declare_queue(QUEUE_OUT)
    
    async with queue_in.iterator() as queue_iter:
        async for message in queue_iter:
            await process_message(message, app, channel)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: Connect to Redis on custom port 
    logger.info("[*] Connecting to Redis...")
    app.state.redis = await aioredis.from_url(redis_url, decode_responses=True)
    app.state.rabbitmq_connection = await aio_pika.connect_robust(rmq_url)
    
    # Start the RabbitMQ consumer as a background task
    task = asyncio.create_task(run_consumer(app))
    logger.info("[*] Service 2 is running...")

    yield
    # Shutdown: Clean up
    task.cancel()
    await app.state.redis.close()

# Initialize the FastAPI app
app = FastAPI(
    title="Service Two API",
    description="A boilerplate FastAPI server",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/")
async def root():
    """
    A simple Hello World endpoint.
    """
    return {"message": "Hello, World! Service Two", "status": "online"}


@app.get("/health")
async def health():
    return {"status": "ok", "service": "Worker-Service-2"}


# This block allows you to run the server by executing: python main.py
if __name__ == "__main__":
    uvicorn.run(
        "main:app", 
        host="0.0.0.0", 
        port=8002, 
        reload=True  # Auto-restarts server when code changes
    )