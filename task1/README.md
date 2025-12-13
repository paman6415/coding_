## Producer-Consumer Pattern (Python Threads) - Enhanced

This project implements an enhanced producer-consumer pattern using Python 3.10+.
Producer threads read from a source list and push items into a bounded shared buffer.
Consumer threads pull items from that buffer into a destination list, using thread synchronization primitives to ensure thread-safe operations.

The buffer implementation is built on top of `queue.Queue` (bounded via `maxsize`), and `threading.Condition` is used to implement explicit `wait()` / `notify_all()` synchronization patterns when waiting for the buffer to drain.

### Enhanced Features

The implementation includes the following features:

- **Multiple Producers & Consumers**: Concurrent execution of multiple producer and consumer threads
- **Priority Queue**: Priority-based item processing with higher priority items processed first
- **Error Handling**: Error handling with retry logic and dead letter queue support
- **Rate Limiting**: Configurable rate limiting for producer threads
- **Statistics & Metrics**: Per-producer and per-consumer statistics tracking
- **Item Transformation**: Item transformation and filtering support in producer threads
- **Thread-Safe Operations**: Thread-safe operations for multi-producer/consumer scenarios

### Project Layout

- `producer_consumer/`
  - `__init__.py`
  - `buffer.py` – shared bounded buffer abstraction
  - `producer.py` – producer thread
  - `consumer.py` – consumer thread
  - `runner.py` – runnable demo and simple analysis helpers
- `tests/`
  - `test_producer_consumer.py`
- `README.md`

### Requirements

- Python 3.10 or higher

Note: Use `python3` command if `python` is not available in your environment.

Only the Python standard library is used; no third-party packages are required.

### Execution

From the task1 directory:

```bash
cd task1
python -m producer_consumer.runner
```

Default behavior:

- Generates a list of integers (1..N) as the source
- Starts a producer and consumer thread communicating via a bounded buffer
- Waits for both threads to complete execution
- Outputs execution summary and sample items from the destination list

Command-line options:

```bash
python -m producer_consumer.runner --items 50 --buffer-size 10 --producer-delay 0.0 --consumer-delay 0.0
```

- `--items` – Number of integers to produce (default: 20)
- `--buffer-size` – Maximum number of items the buffer can hold (default: 5)
- `--producer-delay` – Delay in seconds before the producer puts each item (default: 0.01)
- `--consumer-delay` – Delay in seconds after the consumer handles each item (default: 0.015)
- `--verbose` – Enable verbose output with step-by-step trace of producer sends, consumer receives, and buffer state changes
- `--num-producers` – Number of producer threads (default: 1)
- `--num-consumers` – Number of consumer threads (default: 1)
- `--use-priority` – Enable priority queue mode (higher priority items processed first)
- `--enable-dead-letter` – Enable dead letter queue for failed items
- `--rate-limit` – Rate limit for producers in items per second (default: no limit)
- `--multi-mode` – Enable multi-producer/consumer mode (splits items across producers)
- `--interactive` – Interactive mode: read items from stdin instead of generating numbers

Interactive mode usage:

```bash
python -m producer_consumer.runner --interactive
```

In interactive mode, input each item on a separate line. Terminate input with an empty line. The program executes the producer-consumer logic on the supplied items and displays consumer output.

Combined with verbose mode:

```bash
python -m producer_consumer.runner --interactive --buffer-size 3 --verbose
```

Verbose output includes input items, consumer output, timing information for producer and consumer activity, and buffer state transitions.

### Usage Examples

Multiple producers and consumers:

```bash
python3 -m producer_consumer.runner --items 100 --num-producers 3 --num-consumers 2 --buffer-size 10
```

Priority queue enabled:

```bash
python3 -m producer_consumer.runner --items 50 --use-priority --num-producers 2 --num-consumers 2
```

Rate limiting (10 items per second):

```bash
python3 -m producer_consumer.runner --items 100 --rate-limit 10.0 --num-producers 2
```

Dead letter queue for error tracking:

```bash
python3 -m producer_consumer.runner --items 50 --enable-dead-letter --verbose
```

### Testing

From the task1 directory:

```bash
cd task1
python -m unittest discover -s tests
```

Test suite includes:

- Concurrency tests for the producer-consumer flow
- Count and ordering verification tests
- Unit tests for analysis helpers in `runner.py`
- Multi-producer/consumer tests
- Priority queue functionality tests
- Statistics and metrics tracking tests

### Sample Output

Example execution output:

```text
Starting producer-consumer demo.
We will move 20 integer(s) through a buffer of size 5.
The producer and consumer run in separate threads so that they can work in parallel. Small delays are used to make the interaction visible.
- Producer delay per item : 0.0100 seconds
- Consumer delay per item : 0.0150 seconds

Threads have finished. Checking the results...

Run summary:
- Started with 20 item(s) in the source.
- 20 item(s) ended up in the destination.
- Every item made it across and the order was preserved.
- The transfer took 0.4200 seconds.
- Effective throughput was roughly 47.40 item(s) per second.

Result: the consumer saw exactly the same sequence of items that the producer generated.

First few items in the destination list: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
```

Note: Execution times may vary based on system load and timing. The implementation ensures item counts match, order is preserved, and threads terminate without deadlocks.

### Feature Documentation

#### Multiple Producers & Consumers
- Unique producer ID assignment for tracking
- Concurrent producer execution with work distribution across threads
- Parallel consumer processing
- Thread-safe destination list implementation for concurrent appends
- Sentinel handling for multiple producer termination

#### Priority Queue
- Priority assignment for items (higher numeric value indicates higher priority)
- Priority-based processing order
- Suitable for time-sensitive or urgent task processing

#### Error Handling & Dead Letter Queue
- Dead letter queue for failed item tracking
- Retry logic with exponential backoff
- Item validation and transformation support
- Per-item error tracking

#### Statistics & Metrics
- Per-producer item count tracking
- Per-consumer item count tracking
- Failed item tracking
- Buffer utilization metrics
- Throughput calculation

#### Rate Limiting
- Configurable rate limits for producer threads (items per second)
- Prevents buffer overflow and downstream system overload
- Suitable for API rate limiting scenarios


