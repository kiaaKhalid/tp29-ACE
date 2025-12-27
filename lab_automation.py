import requests
import json
import time
import sys

# Configuration
BASE_URL = "http://localhost:15672/api"
AUTH = ('guest', 'guest')
HEADERS = {'Content-Type': 'application/json'}

def log(step, message):
    print(f"[{step}] {message}")

def wait_for_rabbitmq():
    log("WAIT", "Waiting for RabbitMQ Management API to be ready...")
    for i in range(30):
        try:
            resp = requests.get(f"{BASE_URL}/overview", auth=AUTH)
            if resp.status_code == 200:
                log("WAIT", "RabbitMQ is up and running.")
                return True
        except requests.exceptions.ConnectionError:
            pass
        time.sleep(2)
        print(".", end="", flush=True)
    print("")
    log("ERROR", "RabbitMQ did not start in time.")
    return False

def create_exchange():
    # Step 7 & 8: Create Exchange 2iteExchange
    # Type: direct, Durability: Durable
    log("STEP 7", "Creating Exchange '2iteExchange'...")
    url = f"{BASE_URL}/exchanges/%2f/2iteExchange"
    data = {
        "type": "direct",
        "durable": True,
        "auto_delete": False
    }
    resp = requests.put(url, auth=AUTH, headers=HEADERS, json=data)
    if resp.status_code in [201, 204]:
        log("STEP 7", "Exchange '2iteExchange' created successfully.")
    else:
        log("ERROR", f"Failed to create exchange: {resp.status_code} - {resp.text}")
        sys.exit(1)

def create_queue():
    # Step 9: Create Queue 2iteQueue
    # Type: classic (default), Durability: Durable
    log("STEP 9", "Creating Queue '2iteQueue'...")
    url = f"{BASE_URL}/queues/%2f/2iteQueue"
    data = {
        "durable": True,
        "auto_delete": False,
        "arguments": {}
    }
    resp = requests.put(url, auth=AUTH, headers=HEADERS, json=data)
    if resp.status_code in [201, 204]:
        log("STEP 9", "Queue '2iteQueue' created successfully.")
    else:
        log("ERROR", f"Failed to create queue: {resp.status_code} - {resp.text}")
        sys.exit(1)

def bind_queue():
    # Step 10: Bind 2iteQueue to 2iteExchange
    log("STEP 10", "Binding '2iteQueue' to '2iteExchange'...")
    url = f"{BASE_URL}/bindings/%2f/e/2iteExchange/q/2iteQueue"
    data = {
        "routing_key": "my_key"  # Explicit routing key for testing
    }
    resp = requests.post(url, auth=AUTH, headers=HEADERS, json=data)
    if resp.status_code in [201, 200, 204]: # Location Header created
        log("STEP 10", "Binding created successfully.")
    else:
        log("ERROR", f"Failed to bind queue: {resp.status_code} - {resp.text}")
        sys.exit(1)

def publish_message():
    # Step 11: Publish message
    log("STEP 11", "Publishing message...")
    url = f"{BASE_URL}/exchanges/%2f/2iteExchange/publish"
    data = {
        "properties": {},
        "routing_key": "my_key",
        "payload": "Hi I'm Oussama from RabbitMQ WebUI",
        "payload_encoding": "string"
    }
    resp = requests.post(url, auth=AUTH, headers=HEADERS, json=data)
    if resp.status_code == 200 and resp.json().get("routed") == True:
        log("STEP 11", "Message published successfully.")
    else:
        log("ERROR", f"Failed to publish message: {resp.status_code} - {resp.text}")
        sys.exit(1)

def check_queue_ready():
     # Step 12: Verify message in queue
    log("STEP 12", "Checking queue status...")
    url = f"{BASE_URL}/queues/%2f/2iteQueue"
    
    for i in range(10):
        resp = requests.get(url, auth=AUTH)
        if resp.status_code == 200:
            info = resp.json()
            messages_ready = info.get("messages_ready", 0)
            log("STEP 12", f"Messages ready in queue: {messages_ready}")
            if messages_ready > 0:
                return True
        else:
            log("ERROR", f"Failed to get queue info: {resp.status_code}")
        
        time.sleep(2)
        log("WAIT", "Waiting for stats to update...")

    log("WARN", "No messages found in queue after retries.")
    return False

def consume_message():
    # Step 13: Get message
    log("STEP 13", "Consuming message from '2iteQueue'...")
    url = f"{BASE_URL}/queues/%2f/2iteQueue/get"
    data = {
        "count": 1,
        "ackmode": "ack_requeue_true", # equivalent to "Nack message requeue true" basically just reading it.
        "encoding": "auto"
    }
    resp = requests.post(url, auth=AUTH, headers=HEADERS, json=data)
    if resp.status_code == 200:
        messages = resp.json()
        if messages:
            msg = messages[0]
            payload = msg.get("payload")
            log("STEP 13", f"Received Message: {payload}")
            if payload == "Hi I'm Oussama from RabbitMQ WebUI":
                log("SUCCESS", "Lab TP 29 Completed Successfully!")
            else:
                log("WARN", "Message payload did not match exactly.")
        else:
            log("ERROR", "No messages retrieved.")
    else:
        log("ERROR", f"Failed to consume message: {resp.status_code} - {resp.text}")

if __name__ == "__main__":
    if wait_for_rabbitmq():
        create_exchange()
        create_queue()
        bind_queue()
        publish_message()
        time.sleep(2) # Give it a moment
        if check_queue_ready():
            consume_message()
