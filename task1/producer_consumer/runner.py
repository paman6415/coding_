"""
Entry point for the producer-consumer system demonstration.

Provides command-line interface and execution functions for running
producer-consumer pipelines with various configurations.
"""

from __future__ import annotations

import argparse
import threading
import time
from typing import Any, Callable, Iterable, Sequence

from .buffer import SharedBuffer
from .consumer import Consumer
from .producer import Producer
from collections import defaultdict


def analyze_transfer(
    source: Sequence[Any],
    destination: Sequence[Any],
    duration_seconds: float,
    producer_duration: float | None = None,
    consumer_duration: float | None = None,
) -> dict[str, Any]:
    """Analyze and summarize the results of a producer-consumer run."""
    source_count = len(source)
    destination_count = len(destination)
    order_preserved = list(source) == list(destination)

    throughput = (
        destination_count / duration_seconds if duration_seconds > 0 else float("inf")
    )

    result: dict[str, Any] = {
        "source_count": source_count,
        "destination_count": destination_count,
        "all_transferred": source_count == destination_count and order_preserved,
        "order_preserved": order_preserved,
        "duration_seconds": duration_seconds,
        "throughput_items_per_second": throughput,
    }

    if producer_duration is not None:
        result["producer_duration_seconds"] = producer_duration
    if consumer_duration is not None:
        result["consumer_duration_seconds"] = consumer_duration
    if producer_duration is not None and consumer_duration is not None:
        result["overlap_seconds"] = max(
            0.0, min(producer_duration, consumer_duration)
        )

    return result


def format_analysis(analysis: dict[str, Any]) -> str:
    """Format analysis results as a human-readable summary string."""
    lines = [
        "",
        "Run summary:",
        f"- Started with {analysis['source_count']} item(s) in the source.",
        f"- {analysis['destination_count']} item(s) ended up in the destination.",
    ]

    if analysis["all_transferred"]:
        lines.append("- Every item made it across and the order was preserved.")
    else:
        lines.append(
            "- Some items were lost or the order was changed "
            "(this should not happen in a healthy run)."
        )

    lines.append(f"- The transfer took {analysis['duration_seconds']:.4f} seconds.")
    lines.append(
        f"- Effective throughput was roughly "
        f"{analysis['throughput_items_per_second']:.2f} item(s) per second."
    )

    num_producers = analysis.get("num_producers", 1)
    num_consumers = analysis.get("num_consumers", 1)
    if num_producers > 1 or num_consumers > 1:
        lines.append(f"- Used {num_producers} producer(s) and {num_consumers} consumer(s).")
        
        producer_stats = analysis.get("producer_stats", {})
        consumer_stats = analysis.get("consumer_stats", {})
        if producer_stats:
            lines.append("- Producer statistics:")
            for pid, count in producer_stats.items():
                lines.append(f"  - {pid}: {count} items")
        if consumer_stats:
            lines.append("- Consumer statistics:")
            for cid, count in consumer_stats.items():
                lines.append(f"  - {cid}: {count} items")
        
        failed = analysis.get("failed_count", 0)
        if failed > 0:
            lines.append(f"- {failed} item(s) failed processing.")
        
        dead_letter = analysis.get("dead_letter_count", 0)
        if dead_letter > 0:
            lines.append(f"- {dead_letter} item(s) in dead letter queue.")

    producer_dur = analysis.get("producer_duration_seconds")
    consumer_dur = analysis.get("consumer_duration_seconds")
    overlap = analysis.get("overlap_seconds")

    if producer_dur is not None and consumer_dur is not None and overlap is not None:
        lines.append(
            f"- The producer(s) were active for about {producer_dur:.4f} seconds; "
            f"the consumer(s) for about {consumer_dur:.4f} seconds."
        )
        lines.append(
            f"- They were both working at the same time for roughly {overlap:.4f} seconds."
        )
        if consumer_dur > producer_dur:
            lines.append(
                "- After the producer(s) stopped sending, the consumer(s) kept draining "
                "the remaining items from the buffer."
            )

    return "\n".join(lines)


def run_pipeline(
    source: Iterable[Any],
    buffer_size: int = 5,
    producer_delay: float = 0.01,
    consumer_delay: float = 0.015,
    producer_callback: Callable[[Any], None] | None = None,
    consumer_callback: Callable[[Any], None] | None = None,
    buffer_factory: Callable[[int], SharedBuffer] | None = None,
) -> tuple[list[Any], dict[str, Any]]:
    """Execute a single producer-consumer pipeline and return results."""
    destination: list[Any] = []
    buffer = buffer_factory(buffer_size) if buffer_factory else SharedBuffer(
        maxsize=buffer_size
    )

    producer = Producer(
        list(source),
        buffer,
        delay_seconds=producer_delay,
        on_item=producer_callback,
    )
    consumer = Consumer(
        destination,
        buffer,
        delay_seconds=consumer_delay,
        on_item=consumer_callback,
    )

    start = time.perf_counter()
    producer.start()
    consumer.start()

    producer.join(timeout=10.0)
    producer_done = time.perf_counter()
    consumer.join(timeout=10.0)
    consumer_done = time.perf_counter()
    end = max(producer_done, consumer_done)

    if producer.is_alive() or consumer.is_alive():
        raise RuntimeError("Producer or consumer did not finish as expected")

    buffer.wait_until_empty(timeout=2.0)

    analysis = analyze_transfer(
        source=list(source),
        destination=destination,
        duration_seconds=end - start,
        producer_duration=producer_done - start,
        consumer_duration=consumer_done - start,
    )
    return destination, analysis


class ThreadSafeList:
    """Thread-safe list wrapper for multiple consumers."""
    def __init__(self) -> None:
        self._list: list[Any] = []
        self._lock = threading.Lock()
    
    def append(self, item: Any) -> None:
        with self._lock:
            self._list.append(item)
    
    def __iter__(self):
        with self._lock:
            return iter(self._list.copy())
    
    def __len__(self) -> int:
        with self._lock:
            return len(self._list)
    
    def __getitem__(self, index: int) -> Any:
        with self._lock:
            return self._list[index]
    
    def __list__(self) -> list[Any]:
        with self._lock:
            return self._list.copy()


def run_multi_pipeline(
    sources: list[Iterable[Any]],
    num_consumers: int = 1,
    buffer_size: int = 5,
    producer_delay: float = 0.01,
    consumer_delay: float = 0.015,
    producer_callback: Callable[[Any], None] | None = None,
    consumer_callback: Callable[[Any], None] | None = None,
    buffer_factory: Callable[[int], SharedBuffer] | None = None,
    use_priority: bool = False,
    enable_dead_letter: bool = False,
    rate_limit: float | None = None,
) -> tuple[list[Any], dict[str, Any]]:
    """
    Execute a multi-producer, multi-consumer run and return the destination and analysis.
    
    Args:
        sources: List of iterables, one per producer
        num_consumers: Number of consumer threads to create
        buffer_size: Maximum buffer size
        producer_delay: Delay between items for producers
        consumer_delay: Delay between items for consumers
        producer_callback: Optional callback for each produced item
        consumer_callback: Optional callback for each consumed item
        buffer_factory: Optional factory function for creating buffer
        use_priority: Whether to use priority queue
        enable_dead_letter: Whether to enable dead letter queue
        rate_limit: Optional rate limit (items per second) for producers
    """
    destination = ThreadSafeList()
    
    if buffer_factory:
        buffer = buffer_factory(buffer_size)
    else:
        buffer = SharedBuffer(
            maxsize=buffer_size,
            use_priority=use_priority,
            enable_dead_letter=enable_dead_letter,
        )
    
    if rate_limit is not None:
        buffer.set_rate_limit(rate_limit)
    
    producers: list[Producer] = []
    for idx, source in enumerate(sources):
        producer = Producer(
            list(source),
            buffer,
            delay_seconds=producer_delay,
            on_item=producer_callback,
            name=f"Producer-{idx+1}",
            producer_id=f"producer-{idx+1}",
        )
        producers.append(producer)
    
    consumers: list[Consumer] = []
    for idx in range(num_consumers):
        consumer = Consumer(
            destination,
            buffer,
            delay_seconds=consumer_delay,
            on_item=consumer_callback,
            name=f"Consumer-{idx+1}",
            consumer_id=f"consumer-{idx+1}",
        )
        consumers.append(consumer)
    
    start = time.perf_counter()
    
    for producer in producers:
        producer.start()
    
    for consumer in consumers:
        consumer.start()
    
    producer_times: list[float] = []
    for producer in producers:
        producer.join(timeout=30.0)
        producer_times.append(time.perf_counter())
        if producer.is_alive():
            raise RuntimeError(f"Producer {producer.producer_id} did not finish")
    
    consumer_times: list[float] = []
    for consumer in consumers:
        consumer.join(timeout=30.0)
        consumer_times.append(time.perf_counter())
        if consumer.is_alive():
            raise RuntimeError(f"Consumer {consumer.consumer_id} did not finish")
    
    end = max(max(producer_times) if producer_times else [0], 
              max(consumer_times) if consumer_times else [0])
    
    buffer.wait_until_empty(timeout=5.0)
    
    all_source_items: list[Any] = []
    for source in sources:
        all_source_items.extend(list(source))
    
    destination_list = destination.__list__()
    
    analysis = analyze_transfer(
        source=all_source_items,
        destination=destination_list,
        duration_seconds=end - start,
        producer_duration=max(producer_times) - start if producer_times else None,
        consumer_duration=max(consumer_times) - start if consumer_times else None,
    )
    
    analysis["num_producers"] = len(producers)
    analysis["num_consumers"] = len(consumers)
    analysis["producer_stats"] = buffer.get_all_producer_stats()
    analysis["consumer_stats"] = buffer.get_all_consumer_stats()
    analysis["failed_count"] = buffer.failed_count
    analysis["dead_letter_count"] = buffer.dead_letter_count
    
    producer_item_counts = {p.producer_id: p.items_produced for p in producers}
    consumer_item_counts = {c.consumer_id: c.items_consumed for c in consumers}
    analysis["producer_item_counts"] = producer_item_counts
    analysis["consumer_item_counts"] = consumer_item_counts
    
    return destination_list, analysis


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run a simple producer-consumer demo using a bounded buffer. "
            "You can tweak the number of items, buffer size, and artificial delays."
        )
    )
    parser.add_argument(
        "--items",
        type=int,
        default=20,
        help="How many integers to produce (default: 20).",
    )
    parser.add_argument(
        "--buffer-size",
        type=int,
        default=5,
        help="Maximum number of items the buffer can hold at once (default: 5).",
    )
    parser.add_argument(
        "--producer-delay",
        type=float,
        default=0.01,
        help="Optional delay (in seconds) before the producer puts each item (default: 0.01).",
    )
    parser.add_argument(
        "--consumer-delay",
        type=float,
        default=0.015,
        help="Optional delay (in seconds) after the consumer handles each item (default: 0.015).",
    )
    parser.add_argument(
        "--interactive",
        action="store_true",
        help=(
            "Read items (for example, orders) from standard input instead of "
            "generating integers. Enter one item per line and finish with an "
            "empty line."
        ),
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help=(
            "Print a step-by-step trace of what the producer and consumer are "
            "doing with each item."
        ),
    )
    parser.add_argument(
        "--num-producers",
        type=int,
        default=1,
        help="Number of producer threads (default: 1).",
    )
    parser.add_argument(
        "--num-consumers",
        type=int,
        default=1,
        help="Number of consumer threads (default: 1).",
    )
    parser.add_argument(
        "--use-priority",
        action="store_true",
        help="Use priority queue for items (higher priority items processed first).",
    )
    parser.add_argument(
        "--enable-dead-letter",
        action="store_true",
        help="Enable dead letter queue for failed items.",
    )
    parser.add_argument(
        "--rate-limit",
        type=float,
        default=None,
        help="Rate limit for producers in items per second (default: no limit).",
    )
    parser.add_argument(
        "--multi-mode",
        action="store_true",
        help="Enable multi-producer/consumer mode (splits items across producers).",
    )
    return parser.parse_args()


def _run_interactive(args: argparse.Namespace) -> None:
    print("Interactive mode.")
    print(
        "Enter the items you want the producer to send (for example, order IDs). "
        "Type one per line. Press ENTER on an empty line when you are done.\n"
    )

    source_items: list[str] = []
    while True:
        try:
            line = input("> ").strip()
        except EOFError:
            break
        if not line:
            break
        source_items.append(line)

    if not source_items:
        print("\nNo items were entered; nothing to do.")
        return

    start_time = time.perf_counter()

    producer_cb: Callable[[Any], None] | None = None
    consumer_cb: Callable[[Any], None] | None = None
    buffer_factory: Callable[[int], SharedBuffer] | None = None

    if args.verbose:
        def producer_cb(item: Any) -> None:
            elapsed = time.perf_counter() - start_time
            print(f"[{elapsed:6.3f}s] Producer sent: {item}")

        def consumer_cb(item: Any) -> None:
            elapsed = time.perf_counter() - start_time
            print(f"[{elapsed:6.3f}s] Consumer received: {item}")

        def on_put_wait(size: int, maxsize: int) -> None:
            elapsed = time.perf_counter() - start_time
            print(
                f"[{elapsed:6.3f}s] Buffer is full "
                f"({size}/{maxsize}); producer has to wait."
            )

        def on_get_wait(size: int, maxsize: int) -> None:
            elapsed = time.perf_counter() - start_time
            print(
                f"[{elapsed:6.3f}s] Buffer is empty "
                f"({size}/{maxsize}); consumer has to wait."
            )

        buffer_factory = lambda maxsize: SharedBuffer(
            maxsize=maxsize,
            on_put_wait=on_put_wait,
            on_get_wait=on_get_wait,
        )

    print(
        f"\nYou entered {len(source_items)} item(s). "
        f"We will move them through a buffer of size {args.buffer_size}."
    )
    print(
        "The producer and consumer run in separate threads so that they can "
        "work in parallel. Small delays are used to make the interaction visible."
    )
    print(
        f"- Producer delay per item : {args.producer_delay:.4f} seconds\n"
        f"- Consumer delay per item : {args.consumer_delay:.4f} seconds\n"
    )

    print("Source items (what the producer will send):")
    for idx, item in enumerate(source_items, start=1):
        print(f"  {idx}. {item}")

    destination, analysis = run_pipeline(
        source=source_items,
        buffer_size=args.buffer_size,
        producer_delay=args.producer_delay,
        consumer_delay=args.consumer_delay,
        producer_callback=producer_cb,
        consumer_callback=consumer_cb,
        buffer_factory=buffer_factory,
    )

    print("\nThreads have finished. Checking the results...")
    print(format_analysis(analysis))

    print("\nItems observed by the consumer (destination):")
    for idx, item in enumerate(destination, start=1):
        print(f"  {idx}. {item}")

    if analysis["all_transferred"]:
        print(
            "\nResult: every item the producer sent showed up at the consumer, "
            "in the same order."
        )
    else:
        print(
            "\nResult: something went wrong; the consumer did not receive the "
            "same sequence of items as the producer."
        )


def main() -> None:
    args = parse_args()

    if args.items < 0:
        raise ValueError("items must be non-negative")
    if args.buffer_size <= 0:
        raise ValueError("buffer-size must be positive")
    if args.num_producers < 1:
        raise ValueError("num-producers must be at least 1")
    if args.num_consumers < 1:
        raise ValueError("num-consumers must be at least 1")

    if args.interactive:
        _run_interactive(args)
        return

    source_items = list(range(1, args.items + 1))
    
    if args.multi_mode or args.num_producers > 1 or args.num_consumers > 1:
        _run_multi_mode(args, source_items)
        return

    start_time = time.perf_counter()

    producer_cb: Callable[[Any], None] | None = None
    consumer_cb: Callable[[Any], None] | None = None
    buffer_factory: Callable[[int], SharedBuffer] | None = None

    if args.verbose:
        def producer_cb(item: Any) -> None:
            elapsed = time.perf_counter() - start_time
            print(f"[{elapsed:6.3f}s] Producer sent: {item}")

        def consumer_cb(item: Any) -> None:
            elapsed = time.perf_counter() - start_time
            print(f"[{elapsed:6.3f}s] Consumer received: {item}")

        def on_put_wait(size: int, maxsize: int) -> None:
            elapsed = time.perf_counter() - start_time
            print(
                f"[{elapsed:6.3f}s] Buffer is full "
                f"({size}/{maxsize}); producer has to wait."
            )

        def on_get_wait(size: int, maxsize: int) -> None:
            elapsed = time.perf_counter() - start_time
            print(
                f"[{elapsed:6.3f}s] Buffer is empty "
                f"({size}/{maxsize}); consumer has to wait."
            )

        buffer_factory = lambda maxsize: SharedBuffer(
            maxsize=maxsize,
            on_put_wait=on_put_wait,
            on_get_wait=on_get_wait,
        )

    print("Starting producer-consumer demo.")
    print(
        f"We will move {len(source_items)} integer(s) "
        f"through a buffer of size {args.buffer_size}."
    )
    print(
        "The producer and consumer run in separate threads so that they can "
        "work in parallel. Small delays are used to make the interaction visible."
    )
    print(
        f"- Producer delay per item : {args.producer_delay:.4f} seconds\n"
        f"- Consumer delay per item : {args.consumer_delay:.4f} seconds\n"
    )

    destination, analysis = run_pipeline(
        source=source_items,
        buffer_size=args.buffer_size,
        producer_delay=args.producer_delay,
        consumer_delay=args.consumer_delay,
        producer_callback=producer_cb,
        consumer_callback=consumer_cb,
        buffer_factory=buffer_factory,
    )

    print("Threads have finished. Checking the results...")
    print(format_analysis(analysis))
    if analysis["all_transferred"]:
        print(
            "\nResult: the consumer saw exactly the same sequence of items "
            "that the producer generated."
        )
    else:
        print(
            "\nResult: something went wrong; the consumer did not receive the "
            "same sequence of items as the producer."
        )

    preview = destination[:10]
    if preview:
        print(f"\nFirst few items in the destination list: {preview}")
    else:
        print("\nThe destination list is empty (no items were produced).")


def _run_multi_mode(args: argparse.Namespace, source_items: list[Any]) -> None:
    """Run in multi-producer/consumer mode."""
    import threading
    
    items_per_producer = len(source_items) // args.num_producers
    sources: list[list[Any]] = []
    for i in range(args.num_producers):
        start_idx = i * items_per_producer
        if i == args.num_producers - 1:
            sources.append(source_items[start_idx:])
        else:
            sources.append(source_items[start_idx:start_idx + items_per_producer])
    
    start_time = time.perf_counter()

    producer_cb: Callable[[Any], None] | None = None
    consumer_cb: Callable[[Any], None] | None = None
    buffer_factory: Callable[[int], SharedBuffer] | None = None

    if args.verbose:
        def producer_cb(item: Any) -> None:
            elapsed = time.perf_counter() - start_time
            print(f"[{elapsed:6.3f}s] Producer sent: {item}")

        def consumer_cb(item: Any) -> None:
            elapsed = time.perf_counter() - start_time
            print(f"[{elapsed:6.3f}s] Consumer received: {item}")

        def on_put_wait(size: int, maxsize: int) -> None:
            elapsed = time.perf_counter() - start_time
            print(
                f"[{elapsed:6.3f}s] Buffer is full "
                f"({size}/{maxsize}); producer has to wait."
            )

        def on_get_wait(size: int, maxsize: int) -> None:
            elapsed = time.perf_counter() - start_time
            print(
                f"[{elapsed:6.3f}s] Buffer is empty "
                f"({size}/{maxsize}); consumer has to wait."
            )

        buffer_factory = lambda maxsize: SharedBuffer(
            maxsize=maxsize,
            on_put_wait=on_put_wait,
            on_get_wait=on_get_wait,
            use_priority=args.use_priority,
            enable_dead_letter=args.enable_dead_letter,
        )
    else:
        buffer_factory = lambda maxsize: SharedBuffer(
            maxsize=maxsize,
            use_priority=args.use_priority,
            enable_dead_letter=args.enable_dead_letter,
        )

    print("Starting multi-producer/consumer demo.")
    print(
        f"We will move {len(source_items)} integer(s) "
        f"through a buffer of size {args.buffer_size}."
    )
    print(
        f"Using {args.num_producers} producer(s) and {args.num_consumers} consumer(s)."
    )
    if args.use_priority:
        print("Priority queue is enabled.")
    if args.enable_dead_letter:
        print("Dead letter queue is enabled.")
    if args.rate_limit:
        print(f"Rate limit: {args.rate_limit} items/second.")
    print(
        "The producers and consumers run in separate threads so that they can "
        "work in parallel. Small delays are used to make the interaction visible."
    )
    print(
        f"- Producer delay per item : {args.producer_delay:.4f} seconds\n"
        f"- Consumer delay per item : {args.consumer_delay:.4f} seconds\n"
    )

    destination, analysis = run_multi_pipeline(
        sources=sources,
        num_consumers=args.num_consumers,
        buffer_size=args.buffer_size,
        producer_delay=args.producer_delay,
        consumer_delay=args.consumer_delay,
        producer_callback=producer_cb,
        consumer_callback=consumer_cb,
        buffer_factory=buffer_factory,
        use_priority=args.use_priority,
        enable_dead_letter=args.enable_dead_letter,
        rate_limit=args.rate_limit,
    )

    print("Threads have finished. Checking the results...")
    print(format_analysis(analysis))
    
    if analysis["all_transferred"]:
        print(
            "\nResult: all items were successfully transferred."
        )
    else:
        print(
            "\nResult: some items may have been lost or failed processing."
        )

    preview = destination[:10]
    if preview:
        print(f"\nFirst few items in the destination list: {preview}")
    else:
        print("\nThe destination list is empty (no items were produced).")


if __name__ == "__main__":
    main()
