"""
Thread-safe bounded queue implementation for producer-consumer coordination.

Provides a synchronized buffer supporting multiple producers and consumers with
priority-based processing, rate limiting, and comprehensive error tracking.
"""

from __future__ import annotations

import queue
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable

TERMINATION_SIGNAL: Any = object()


@dataclass
class QueueItemInfo:
    """Metadata for queued items."""
    source_id: str
    enqueue_time: float
    item_priority: int = 0
    attempt_count: int = 0


class PrioritizedElement:
    """Wrapper for priority-based item ordering."""
    def __init__(self, content: Any, info: QueueItemInfo):
        self.content = content
        self.info = info
    
    def __lt__(self, other: PrioritizedElement) -> bool:
        return self.info.item_priority > other.info.item_priority


class BoundedQueue:
    """
    Thread-safe bounded queue supporting multiple producers and consumers.
    
    Supports priority ordering, rate limiting, error tracking, and dead letter queue.
    """

    def __init__(
        self,
        capacity: int | None = None,
        maxsize: int | None = None,
        put_wait_callback: Callable[[int, int], None] | None = None,
        get_wait_callback: Callable[[int, int], None] | None = None,
        on_put_wait: Callable[[int, int], None] | None = None,
        on_get_wait: Callable[[int, int], None] | None = None,
        priority_mode: bool = False,
        use_priority: bool = False,
        dead_letter_enabled: bool = False,
        enable_dead_letter: bool = False,
    ) -> None:
        queue_size = capacity if capacity is not None else (maxsize if maxsize is not None else 5)
        if queue_size <= 0:
            raise ValueError("Queue capacity must be positive")
        
        put_callback = put_wait_callback or on_put_wait
        get_callback = get_wait_callback or on_get_wait
        priority_enabled = priority_mode or use_priority
        dead_letter_on = dead_letter_enabled or enable_dead_letter

        if priority_enabled:
            self._internal_queue: queue.Queue[Any] = queue.PriorityQueue(queue_size)
        else:
            self._internal_queue: queue.Queue[Any] = queue.Queue(queue_size)
        
        self._sync_lock = threading.Condition()
        self._total_enqueued = 0
        self._total_dequeued = 0
        self._total_errors = 0
        
        self._registered_producers: set[str] = set()
        self._producer_completion_status: dict[str, bool] = {}
        self._producer_mutex = threading.Lock()
        
        self._registered_consumers: set[str] = set()
        self._consumer_mutex = threading.Lock()
        
        self._producer_metrics: dict[str, int] = defaultdict(int)
        self._consumer_metrics: dict[str, int] = defaultdict(int)
        
        self._failed_items: list[tuple[Any, str, str]] = []
        self._dead_letter_enabled = dead_letter_on
        
        self._previous_enqueue_time: float = 0.0
        self._enqueue_rate_cap: float | None = None
        
        self._put_wait_callback = put_callback
        self._get_wait_callback = get_callback
        self._priority_mode = priority_enabled

    @property
    def capacity(self) -> int:
        return self._internal_queue.maxsize
    
    @property
    def maxsize(self) -> int:
        return self._internal_queue.maxsize

    @property
    def enqueued_count(self) -> int:
        with self._sync_lock:
            return self._total_enqueued
    
    @property
    def produced_count(self) -> int:
        with self._sync_lock:
            return self._total_enqueued

    @property
    def dequeued_count(self) -> int:
        with self._sync_lock:
            return self._total_dequeued
    
    @property
    def consumed_count(self) -> int:
        with self._sync_lock:
            return self._total_dequeued
    
    @property
    def error_count(self) -> int:
        with self._sync_lock:
            return self._total_errors
    
    @property
    def registered_producer_count(self) -> int:
        with self._producer_mutex:
            return len(self._registered_producers)
    
    @property
    def current_size(self) -> int:
        return self._internal_queue.qsize()
    
    @property
    def size(self) -> int:
        return self._internal_queue.qsize()
    
    @property
    def dead_letter_size(self) -> int:
        return len(self._failed_items)
    
    @property
    def dead_letter_count(self) -> int:
        return len(self._failed_items)
    
    @property
    def failed_count(self) -> int:
        with self._sync_lock:
            return self._total_errors
    
    def add_producer(self, producer_identifier: str) -> None:
        """Register a producer with the queue."""
        with self._producer_mutex:
            self._registered_producers.add(producer_identifier)
            self._producer_completion_status[producer_identifier] = False
    
    def register_producer(self, producer_identifier: str) -> None:
        self.add_producer(producer_identifier)
    
    def remove_producer(self, producer_identifier: str) -> None:
        """Unregister a producer from the queue."""
        with self._producer_mutex:
            self._registered_producers.discard(producer_identifier)
    
    def unregister_producer(self, producer_identifier: str) -> None:
        self.remove_producer(producer_identifier)
    
    def add_consumer(self, consumer_identifier: str) -> None:
        """Register a consumer with the queue."""
        with self._consumer_mutex:
            self._registered_consumers.add(consumer_identifier)
    
    def register_consumer(self, consumer_identifier: str) -> None:
        self.add_consumer(consumer_identifier)
    
    def remove_consumer(self, consumer_identifier: str) -> None:
        """Unregister a consumer from the queue."""
        with self._consumer_mutex:
            self._registered_consumers.discard(consumer_identifier)
    
    def unregister_consumer(self, consumer_identifier: str) -> None:
        self.remove_consumer(consumer_identifier)
    
    def get_registered_consumer_count(self) -> int:
        """Return the count of registered consumers."""
        with self._consumer_mutex:
            return len(self._registered_consumers)
    
    def get_active_consumer_count(self) -> int:
        return self.get_registered_consumer_count()
    
    def get_producer_metric(self, producer_identifier: str) -> int:
        """Return item count for a specific producer."""
        return self._producer_metrics.get(producer_identifier, 0)
    
    def get_producer_stats(self, producer_identifier: str) -> int:
        return self.get_producer_metric(producer_identifier)
    
    def get_consumer_metric(self, consumer_identifier: str) -> int:
        """Return item count for a specific consumer."""
        return self._consumer_metrics.get(consumer_identifier, 0)
    
    def get_consumer_stats(self, consumer_identifier: str) -> int:
        return self.get_consumer_metric(consumer_identifier)
    
    def get_all_producer_metrics(self) -> dict[str, int]:
        """Return metrics for all producers."""
        return dict(self._producer_metrics)
    
    def get_all_producer_stats(self) -> dict[str, int]:
        return self.get_all_producer_metrics()
    
    def get_all_consumer_metrics(self) -> dict[str, int]:
        """Return metrics for all consumers."""
        return dict(self._consumer_metrics)
    
    def get_all_consumer_stats(self) -> dict[str, int]:
        return self.get_all_consumer_metrics()
    
    def get_failed_items(self) -> list[tuple[Any, str, str]]:
        """Return all items in the dead letter queue."""
        return list(self._failed_items)
    
    def configure_rate_limit(self, max_items_per_second: float | None) -> None:
        """Set maximum enqueue rate in items per second."""
        self._enqueue_rate_cap = max_items_per_second

    def enqueue(
        self,
        element: Any,
        producer_identifier: str = "default",
        element_priority: int = 0,
        priority: int = 0,
        item_info: QueueItemInfo | None = None,
        metadata: QueueItemInfo | None = None,
    ) -> None:
        """Add an element to the queue with optional priority and rate limiting."""
        actual_priority = element_priority if element_priority != 0 else priority
        actual_info = item_info or metadata
        
        if self._enqueue_rate_cap is not None:
            now = time.monotonic()
            required_interval = 1.0 / self._enqueue_rate_cap
            elapsed_since_last = now - self._previous_enqueue_time
            if elapsed_since_last < required_interval:
                time.sleep(required_interval - elapsed_since_last)
            self._previous_enqueue_time = time.monotonic()
        
        if self._internal_queue.full() and self._put_wait_callback is not None:
            self._put_wait_callback(self._internal_queue.qsize(), self._internal_queue.maxsize)

        if self._priority_mode:
            if element is TERMINATION_SIGNAL:
                item_info = QueueItemInfo(
                    source_id=producer_identifier,
                    enqueue_time=time.monotonic(),
                    item_priority=-999999,
                )
                queue_element = PrioritizedElement(TERMINATION_SIGNAL, item_info)
            else:
                if actual_info is None:
                    actual_info = QueueItemInfo(
                        source_id=producer_identifier,
                        enqueue_time=time.monotonic(),
                        item_priority=actual_priority,
                    )
                queue_element = PrioritizedElement(element, actual_info)
        else:
            queue_element = element

        self._internal_queue.put(queue_element, block=True)

        if element is TERMINATION_SIGNAL:
            with self._producer_mutex:
                self._producer_completion_status[producer_identifier] = True
            return

        with self._sync_lock:
            self._total_enqueued += 1
            self._producer_metrics[producer_identifier] += 1
            self._sync_lock.notify_all()
    
    def put(self, item: Any, producer_id: str = "default", priority: int = 0, metadata: QueueItemInfo | None = None) -> None:
        self.enqueue(element=item, producer_identifier=producer_id, priority=priority, metadata=metadata)

    def dequeue(self, consumer_identifier: str = "default") -> Any:
        """Remove and return an element from the queue, blocking if empty."""
        if self._internal_queue.empty() and self._get_wait_callback is not None:
            self._get_wait_callback(self._internal_queue.qsize(), self._internal_queue.maxsize)

        queue_element = self._internal_queue.get(block=True)

        if self._priority_mode:
            if isinstance(queue_element, PrioritizedElement):
                element = queue_element.content
            else:
                element = queue_element
        else:
            element = queue_element

        if element is TERMINATION_SIGNAL:
            return element

        with self._sync_lock:
            self._total_dequeued += 1
            self._consumer_metrics[consumer_identifier] += 1
            self._sync_lock.notify_all()

        return element
    
    def get(self, consumer_id: str = "default") -> Any:
        return self.dequeue(consumer_identifier=consumer_id)
    
    def record_failure(self, element: Any, producer_identifier: str, error_message: str) -> None:
        """Record a failed element in error tracking and dead letter queue."""
        with self._sync_lock:
            self._total_errors += 1
            if self._dead_letter_enabled:
                self._failed_items.append((element, producer_identifier, error_message))
    
    def mark_failed(self, item: Any, producer_id: str, error: str) -> None:
        self.record_failure(item, producer_id, error)

    def wait_for_drain(self, timeout_seconds: float | None = None) -> bool:
        """Block until queue is fully drained or timeout occurs."""
        deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds

        with self._sync_lock:
            while self._total_enqueued != self._total_dequeued or not self._internal_queue.empty():
                if timeout_seconds is None:
                    self._sync_lock.wait()
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    self._sync_lock.wait(timeout=remaining)

            return True
    
    def wait_until_empty(self, timeout: float | None = None) -> bool:
        return self.wait_for_drain(timeout_seconds=timeout)
    
    def are_all_producers_complete(self) -> bool:
        """Check if all registered producers have sent termination signals."""
        with self._producer_mutex:
            if not self._registered_producers:
                return True
            return all(
                self._producer_completion_status.get(pid, False)
                for pid in self._registered_producers
            )
    
    def all_producers_done(self) -> bool:
        return self.are_all_producers_complete()
    
    def set_rate_limit(self, items_per_second: float | None) -> None:
        self.configure_rate_limit(items_per_second)


SharedBuffer = BoundedQueue
SENTINEL = TERMINATION_SIGNAL
ItemMetadata = QueueItemInfo
PriorityItem = PrioritizedElement
