# Pipeline Scaling Performance Test

A demonstration project showcasing **scalable asynchronous pipeline processing** in Kubernetes using **RabbitMQ**, **Redis**, and **KEDA autoscaling**.

## 🎯 Overview

This project implements a multi-stage processing pipeline that starts with a single API request and demonstrates how it can scale automatically based on queue depth. The pipeline handles complex workflows where:

- **Service One** acts as the API gateway—receives requests, initiates processing, and waits for pipeline completion
- **Service Two** acts as a splitter—receives a task and splits it into multiple subtasks for the next stage
- **Service Three** is the finisher—processes individual tasks and publishes completion signals

### Key Features

✅ **Horizontal Pod Autoscaling (HPA)** — Services scale based on demand  
✅ **KEDA Integration** — Automatically scales based on RabbitMQ queue depth  
✅ **RabbitMQ as Load Balancer** — Distributes work across worker instances  
✅ **Redis Semaphore Pattern** — Tracks request completion across multiple stages  
✅ **Redis Pub/Sub** — Notifies the API gateway when all processing is complete  
✅ **Multi-Stage Workflows** — Handles branching pipelines where 1 request → N subtasks  

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     API Request (Service One)                   │
│                                                                  │
│  1. Generate unique request_id                                  │
│  2. Initialize Redis semaphore with count of all tasks          │
│  3. Publish messages to RabbitMQ (queue_1)                      │
│  4. Wait for completion via Redis Pub/Sub                       │
└─────────────────────────────────────────────────────────────────┘
                              ⬇️ queue_1
┌─────────────────────────────────────────────────────────────────┐
│              Service Two (Splitter - KEDA Autoscaled)           │
│                                                                  │
│  1. Consume messages from queue_1                               │
│  2. Process task (e.g., split into N subtasks)                  │
│  3. Increment Redis semaphore by N subtasks                     │
│  4. Publish N new messages to queue_2                           │
│  5. Decrement Redis semaphore (own completion)                  │
└─────────────────────────────────────────────────────────────────┘
                              ⬇️ queue_2
┌─────────────────────────────────────────────────────────────────┐
│             Service Three (Finisher - KEDA Autoscaled)          │
│                                                                  │
│  1. Consume messages from queue_2                               │
│  2. Process final task                                          │
│  3. Decrement Redis semaphore                                   │
│  4. If semaphore == 0: Publish completion via Redis Pub/Sub     │
└─────────────────────────────────────────────────────────────────┘

Redis Semaphore Pattern:
  - Initial value: count of initial messages
  - Incremented when a service creates more tasks for next stage
  - Decremented when a service completes its work
  - When reaches 0: all processing complete → trigger notification
```

---

## 🚀 Quick Start

### Prerequisites

- **Docker Desktop** (with Kubernetes enabled) or **Minikube**
- **kubectl** CLI installed
- **Python 3.9+** (for local development)
- **Git**

### 1. Clone & Navigate

```bash
cd /path/to/test-redis
```

### 2. Make Deploy Script Executable

```bash
chmod +x deploy.sh
```

### 3. Build & Deploy

```bash
./deploy.sh
```

This script will:
- Build Docker images for all three services
- Install KEDA (if not already present)
- Apply all Kubernetes manifests (pipeline.yaml)
- Watch pod deployment status

### 4. Verify Deployment

```bash
# Check all pods are running
kubectl get pods

# Check services
kubectl get services

# View KEDA scalers
kubectl get scaledobjects
```

---

## 🧪 Testing the Pipeline

### 1. Port-Forward the Service (Required)

```bash
# Enable port-forwarding to access Service One from localhost
kubectl port-forward service/service-one-entrypoint 8080:80

# This keeps running in the terminal. Open a new terminal for testing.
```

### 2. Send a Test Request

Open a new terminal (keep port-forward running in the first one):

```bash
# Single request
curl -X POST http://localhost:8080/one \
  -H "Content-Type: application/json" \
  -d '{"name": "Service Test", "description": "Sending a message through the pipeline"}'
```

Expected response: The API will block and wait for all stages to complete, then return.

### 3. Send Bulk Requests to Trigger Scaling

```bash
# Send 20 requests rapidly to fill the queues and trigger KEDA scaling
for i in {1..20}; do 
  curl -X POST http://localhost:8080/one \
    -H "Content-Type: application/json" \
    -d "{\"name\": \"Test $i\", \"description\": \"Bulk test message\"}" &
done
wait
```

### 4. Watch the Pods Scale

Open another terminal:

```bash
# In another terminal, watch scaling in real-time
kubectl get pods -w

# Or watch with timestamps
watch -n 2 kubectl get pods
```

---

## 📊 Monitoring & Debugging

### View Logs from a Specific Service

```bash
# Service One (API Gateway)
kubectl logs -f deployment/service-one

# Service Two (Splitter)
kubectl logs -f deployment/service-two

# Service Three (Finisher)
kubectl logs -f deployment/service-three

# Follow specific pod
kubectl logs -f pod/service-two-XXXXX
```

### Check RabbitMQ Queue Depth

```bash
# Forward RabbitMQ management port
kubectl port-forward service/rabbitmq-service 15672:15672

# Open browser: http://localhost:15672
# Login: admin / password123
# Navigate to "Queues" to see queue_1 and queue_2 depth
```

### Check Redis State

```bash
# Forward Redis port
kubectl port-forward service/redis-service 6379:6379

# In another terminal, connect to Redis
redis-cli

# Common commands:
> KEYS *              # View all request IDs (semaphores)
> GET <request_id>    # Check semaphore value for a request
> INFO                # Server info
```

### View KEDA Scaler Status

```bash
# Check which scalers are active
kubectl get scaledobjects

# Detailed info on a specific scaler
kubectl describe scaledobject service-two-scaler
kubectl describe scaledobject service-three-scaler

# View HPA events
kubectl describe hpa keda-hpa-service-two-scaler
kubectl describe hpa keda-hpa-service-three-scaler
```

### Watch Autoscaling Events

```bash
# Monitor HPA activity (live)
kubectl get hpa -w

# Detailed view
kubectl describe hpa keda-hpa-service-three-scaler
```

---

## 🔧 Local Development (Docker Compose)

To run services locally without Kubernetes:

```bash
docker-compose up
```

This starts:
- Redis on `localhost:6379`
- RabbitMQ on `localhost:5672` (AMQP) and `15672` (Management UI)

Then run services in separate terminals:

```bash
# Terminal 1 - Service One
cd service-one && python main.py

# Terminal 2 - Service Two
cd service-two && python main.py

# Terminal 3 - Service Three
cd service-three && python main.py
```

Test locally:
```bash
curl -X POST http://localhost:8001/one \
  -H "Content-Type: application/json" \
  -d '{"name": "Local Test", "description": "Testing locally"}'
```

---

## 📁 Project Structure

```
.
├── deploy.sh                 # Automated deployment script
├── docker-compose.yml        # Local development stack
├── pipeline.yaml             # Kubernetes manifests
├── readme.md                 # This file
├── requirements.txt          # Shared Python dependencies
│
├── service-one/              # API Gateway & Orchestrator
│   ├── main.py
│   ├── dockerfile
│   └── requirements.txt
│
├── service-two/              # Message Splitter (Queue: queue_1 → queue_2)
│   ├── main.py
│   ├── dockerfile
│   └── requirements.txt
│
└── service-three/            # Task Finisher (Queue: queue_2)
    ├── main.py
    ├── dockerfile
    └── requirements.txt
```

---

## 🔄 Data Flow Example

**Scenario:** One API request that generates 8 subtasks, each splits into 9 tasks.

```
Step 1: API Request arrives
  - request_id = "abc-123"
  - Redis set: "abc-123" → 8 (8 messages to Service Two)
  - Publish 8 messages to queue_1

Step 2: Service Two processes (KEDA may scale up)
  - Each of 8 messages is processed
  - Each generates 9 subtasks → 8 × 9 = 72 subtasks
  - Redis increment: "abc-123" += 72 → total now 80
  - Publish 72 messages to queue_2
  - Redis decrement for each completion: 8 decrements
  - Total remaining: 80 - 8 = 72

Step 3: Service Three processes (KEDA scales for 72 messages)
  - Each of 72 messages is processed
  - Redis decrement for each: 72 decrements
  - When counter reaches 0 → completion detected
  - Publish "DONE" to Redis Pub/Sub channel "completed:abc-123"

Step 4: API Gateway receives completion signal
  - Unsubscribes from Pub/Sub
  - Returns response to client
```

---

## ⚙️ Configuration

### RabbitMQ Credentials (in `pipeline.yaml`)

```yaml
RABBITMQ_DEFAULT_USER: "admin"
RABBITMQ_DEFAULT_PASS: "password123"
```

### KEDA Scaling Triggers (in `pipeline.yaml`)

**Service Two:**
- Scales based on `queue_1` depth
- Trigger: Queue length > 5 messages
- Min replicas: 1 | Max replicas: 5

**Service Three:**
- Scales based on `queue_2` depth
- Trigger: Queue length > 5 messages
- Min replicas: 1 | Max replicas: 10

To adjust scaling thresholds, edit `pipeline.yaml`:
```yaml
triggers:
  - type: rabbitmq
    metadata:
      value: "5"        # Scale when queue > 5 messages
```

---

## 🛑 Cleanup

### Remove All Kubernetes Deployments

```bash
kubectl delete -f pipeline.yaml
```

### Remove KEDA (Optional)

```bash
kubectl delete -f https://github.com/kedacore/keda/releases/download/v2.12.0/keda-2.12.0.yaml
```

### Stop Docker Compose

```bash
docker-compose down
```

---

## 📝 Important Notes

1. **Redis Pub/Sub is ephemeral** — Messages are only delivered to subscribers that are already listening. The API gateway must subscribe *before* the last task completes.

2. **Semaphore is atomic** — Redis `DECR` is atomic, ensuring no race conditions when multiple workers finish simultaneously.

3. **KEDA requires metrics server** — Docker Desktop and Minikube typically have this pre-installed. If scaling doesn't work, check:
   ```bash
   kubectl get deployment metrics-server -n kube-system
   ```

4. **Queue messages are durably stored** — RabbitMQ persists messages; if a worker crashes, the message is re-queued.

5. **This is a demo** — For production, consider:
   - Dead letter queues for failed messages
   - Message retry policies
   - Persistent storage for request state
   - Distributed tracing (Jaeger, Zipkin)
   - Request timeouts
   - Error handling and rollbacks

---

## 🐛 Troubleshooting

### Pods not starting?
```bash
# Check pod events
kubectl describe pod <pod-name>

# Check logs
kubectl logs <pod-name>
```

### Services can't connect to RabbitMQ/Redis?
```bash
# Verify init containers completed successfully
kubectl describe pod <pod-name> | grep -A 5 "init"

# Test connectivity from a pod
kubectl run debug --image=busybox -it -- sh
> nc -zv redis-service 6379
> nc -zv rabbitmq-service 5672
```

### KEDA not scaling?
```bash
# Check ScaledObject status
kubectl describe scaledobject service-two-scaler

# View KEDA operator logs
kubectl logs -n keda -l app=keda-operator-main
```

### Stuck waiting for completion in Service One?
```bash
# Check if Redis Pub/Sub is working
redis-cli
> SUBSCRIBE completed:* (in one terminal)
> PUBLISH completed:test-id DONE (in another)
```

---

## 📚 Additional Resources

- [KEDA Documentation](https://keda.sh/docs/)
- [RabbitMQ with Python (aio-pika)](https://aio-pika.readthedocs.io/)
- [Redis Async (aioredis)](https://aioredis.readthedocs.io/)
- [Kubernetes Horizontal Pod Autoscaling](https://kubernetes.io/docs/tasks/run-application/horizontal-pod-autoscale/)
- [FastAPI Documentation](https://fastapi.tiangolo.com/)