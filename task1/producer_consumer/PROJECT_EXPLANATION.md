# Producer-Consumer Project - Simple Explanation

## 🎯 What is This Project?

This project implements a **Producer-Consumer Pattern** using Python threads. Think of it like a **restaurant kitchen**:

- **Producers** = Chefs (cooking food/creating items)
- **Buffer** = The serving counter (where food waits)
- **Consumers** = Waiters (taking food to customers/processing items)

The producers create items and put them in a shared buffer. Consumers take items from the buffer and process them. They work **simultaneously** (in parallel) using threads.

---

## 📁 Project Structure

```
producer_consumer/
├── buffer.py      → The shared storage (like a counter)
├── producer.py    → Threads that create items
├── consumer.py    → Threads that process items
└── runner.py      → Main program that runs everything
```

---

## 🔍 Detailed Component Explanation

### 1. **Buffer (buffer.py)** - The Shared Storage

**What it does:**
- Acts like a **waiting area** or **queue** where items are stored
- Has a **maximum size** (like a counter that can only hold 5 plates)
- Is **thread-safe** (multiple producers/consumers can use it safely at the same time)

**Key Features:**
- **Bounded Queue**: Has a maximum capacity (e.g., can hold 5 items max)
- **Priority Support**: Can process high-priority items first
- **Rate Limiting**: Can limit how fast items are added
- **Dead Letter Queue**: Stores items that failed processing
- **Metrics Tracking**: Tracks how many items each producer/consumer handled

**Example:**
```python
# Create a buffer that can hold 5 items
buffer = SharedBuffer(maxsize=5)

# Producer puts item in buffer
buffer.enqueue("Item 1", producer_identifier="Producer-1")

# Consumer takes item from buffer
item = buffer.dequeue(consumer_identifier="Consumer-1")
```

**Real-world analogy:**
- Like a **mailbox** with limited slots
- When full, producers must wait
- When empty, consumers must wait

---

### 2. **Producer (producer.py)** - The Item Creator

**What it does:**
- Runs in a **separate thread** (works independently)
- Reads items from a **source** (like a list)
- Puts items into the **buffer** one by one
- Can **transform** items before adding them
- Can **filter** items (skip some)
- Sends a **termination signal** when done

**Key Features:**
- **Transformation**: Can modify items before adding (e.g., convert to uppercase)
- **Filtering**: Can skip certain items (e.g., only add even numbers)
- **Retry Logic**: Retries if adding to buffer fails
- **Delay**: Can add delays between items (simulate slow production)
- **Error Tracking**: Tracks successful and failed items

**Example:**
```python
# Create a producer that reads from a list
source = [1, 2, 3, 4, 5]
producer = Producer(
    source=source,
    buffer=buffer,
    delay_seconds=0.01,  # Wait 0.01 seconds between items
    producer_id="Producer-1"
)

# Start the producer (runs in background thread)
producer.start()
```

**Real-world analogy:**
- Like a **factory assembly line** worker
- Takes raw materials (source items)
- Processes them (transforms/filters)
- Places finished products on a conveyor belt (buffer)

**Flow:**
```
Source Items → Transform → Filter → Buffer
[1, 2, 3]    → [1, 2, 3] → [2]   → Buffer
```

---

### 3. **Consumer (consumer.py)** - The Item Processor

**What it does:**
- Runs in a **separate thread** (works independently)
- Takes items from the **buffer**
- Processes items (can transform them)
- Stores results in a **destination** (like a list)
- Handles **termination signals** properly
- Stops when all producers are done and buffer is empty

**Key Features:**
- **Validation**: Can check if items are valid before processing
- **Processing**: Can transform items (e.g., multiply by 2)
- **Retry Logic**: Retries if processing fails
- **Delay**: Can add delays between items (simulate slow processing)
- **Error Tracking**: Tracks successful and failed items
- **Termination Handling**: Properly stops when all work is done

**Example:**
```python
# Create a consumer that stores results in a list
destination = []
consumer = Consumer(
    destination=destination,
    buffer=buffer,
    delay_seconds=0.015,  # Wait 0.015 seconds between items
    consumer_id="Consumer-1"
)

# Start the consumer (runs in background thread)
consumer.start()
```

**Real-world analogy:**
- Like a **warehouse worker**
- Takes packages from a loading dock (buffer)
- Processes them (checks, labels, etc.)
- Places them in storage (destination)

**Flow:**
```
Buffer → Validate → Process → Destination
[2]    → [2]      → [4]     → [4]
```

---

### 4. **Runner (runner.py)** - The Orchestrator

**What it does:**
- **Main entry point** of the program
- Creates producers, consumers, and buffer
- Starts all threads
- Waits for completion
- Provides **analysis** and **statistics**
- Supports **command-line interface**

**Key Functions:**
- `run_pipeline()`: Runs a simple 1-producer, 1-consumer setup
- `run_multi_pipeline()`: Runs multiple producers and consumers
- `analyze_transfer()`: Analyzes results (throughput, order, etc.)
- `main()`: Command-line interface

**Example Usage:**
```bash
# Run with 20 items, buffer size 5
python -m task1.producer_consumer.runner --items 20 --buffer-size 5

# Run with 2 producers and 3 consumers
python -m task1.producer_consumer.runner --items 100 --num-producers 2 --num-consumers 3

# Run with priority queue enabled
python -m task1.producer_consumer.runner --items 50 --use-priority
```

---

## 🔄 Complete Flow Example

Let's trace through a simple example:

### Setup:
```python
source = [1, 2, 3, 4, 5]  # Items to process
buffer = SharedBuffer(maxsize=3)  # Buffer can hold 3 items
destination = []  # Where results go
```

### Step-by-Step Flow:

1. **Producer starts** (in background thread):
   - Reads item `1` from source
   - Waits 0.01 seconds
   - Puts `1` in buffer → Buffer: `[1]`

2. **Consumer starts** (in background thread):
   - Tries to get item from buffer
   - Gets `1` → Buffer: `[]`
   - Processes it (maybe multiplies by 2)
   - Stores `2` in destination → Destination: `[2]`
   - Waits 0.015 seconds

3. **Producer continues**:
   - Reads item `2` → Buffer: `[2]`
   - Reads item `3` → Buffer: `[2, 3]`
   - Reads item `4` → Buffer: `[2, 3, 4]` (FULL!)
   - Tries to read `5` but buffer is full → **WAITS**

4. **Consumer continues**:
   - Gets `2` → Buffer: `[3, 4]` → Destination: `[2, 4]`
   - Gets `3` → Buffer: `[4]` → Destination: `[2, 4, 6]`
   - Buffer now has space, producer can continue

5. **Producer continues** (buffer has space):
   - Puts `5` → Buffer: `[4, 5]`

6. **Process continues** until all items are processed

7. **Termination**:
   - Producer sends termination signal when done
   - Consumer receives signal, checks if all producers done
   - Consumer processes remaining items
   - Consumer stops when buffer is empty

### Final Result:
```
Source:      [1, 2, 3, 4, 5]
Destination: [2, 4, 6, 8, 10]  (if consumer multiplies by 2)
```

---

## 🎨 Advanced Features

### 1. **Priority Queue**
Items with higher priority are processed first:
```python
buffer = SharedBuffer(maxsize=5, use_priority=True)
buffer.enqueue("Low priority", priority=1)
buffer.enqueue("High priority", priority=10)  # Processed first!
```

### 2. **Multiple Producers/Consumers**
```python
# 2 producers, 3 consumers
sources = [[1, 2, 3], [4, 5, 6]]  # Split items
run_multi_pipeline(sources, num_consumers=3)
```

### 3. **Rate Limiting**
Limit how fast items are added:
```python
buffer.set_rate_limit(10.0)  # Max 10 items per second
```

### 4. **Dead Letter Queue**
Store failed items for later inspection:
```python
buffer = SharedBuffer(enable_dead_letter=True)
# Failed items stored in buffer.get_failed_items()
```

### 5. **Transformation & Filtering**
```python
# Producer transforms items
producer = Producer(
    source=[1, 2, 3, 4, 5],
    buffer=buffer,
    transform=lambda x: x * 2,  # Multiply by 2
    filter_func=lambda x: x > 2  # Only items > 2
)
```

---

## 📊 Real-World Use Cases

1. **Web Scraping**: 
   - Producers: Fetch URLs
   - Buffer: Queue of URLs to process
   - Consumers: Parse HTML content

2. **Image Processing**:
   - Producers: Read image files
   - Buffer: Queue of images
   - Consumers: Apply filters/resize

3. **Data Pipeline**:
   - Producers: Read from database
   - Buffer: Queue of records
   - Consumers: Transform and write to another database

4. **Log Processing**:
   - Producers: Read log files
   - Buffer: Queue of log entries
   - Consumers: Analyze and aggregate

---

## 🔑 Key Concepts

### Thread Safety
- Multiple threads can access the buffer **safely**
- Uses **locks** and **condition variables** to prevent conflicts
- No data corruption even with multiple producers/consumers

### Blocking Operations
- **Producer blocks** when buffer is full (waits for space)
- **Consumer blocks** when buffer is empty (waits for items)
- This prevents errors and ensures proper coordination

### Termination Coordination
- Producers send a **termination signal** when done
- Consumers check if all producers are done
- Consumers process remaining items before stopping
- Ensures no items are lost

### Metrics & Monitoring
- Tracks items per producer/consumer
- Tracks errors and failures
- Provides throughput statistics
- Helps debug and optimize

---

## 🚀 How to Run

### Simple Example:
```bash
cd task1/producer_consumer
python runner.py --items 20 --buffer-size 5 --verbose
```

### Multi-Producer/Consumer:
```bash
python runner.py --items 100 --num-producers 3 --num-consumers 2 --use-priority
```

### Interactive Mode:
```bash
python runner.py --interactive
# Then type items one per line
```

---

## 📝 Summary

**In Simple Terms:**
- **Producers** create items and put them in a **shared buffer**
- **Consumers** take items from the buffer and process them
- They work **simultaneously** using threads
- The buffer **coordinates** between them (prevents conflicts)
- The system handles **errors**, **priorities**, and **termination** properly

**Why Use This Pattern?**
- **Efficiency**: Producers and consumers work in parallel
- **Flexibility**: Can scale by adding more producers/consumers
- **Reliability**: Handles errors and ensures no data loss
- **Control**: Can prioritize, rate-limit, and monitor

This is a **classic concurrency pattern** used in many real-world systems!
