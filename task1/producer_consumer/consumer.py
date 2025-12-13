"""
Consumer thread implementation for processing items from a shared queue.

Provides support for multiple concurrent consumers with termination signal handling,
error management, item validation, and processing callbacks.
"""

from __future__ import annotations

import threading
import time
import uuid
from typing import Any, Callable, MutableSequence

from .buffer import TERMINATION_SIGNAL, BoundedQueue


class ItemConsumer(threading.Thread):
    """
    Consumer thread that processes items from a shared queue.
    
    Supports validation, transformation, error handling, and proper termination
    coordination with multiple producers and consumers.
    """

    def __init__(
        self,
        destination: MutableSequence[Any],
        buffer: BoundedQueue,
        delay_seconds: float = 0.0,
        on_item: Callable[[Any], None] | None = None,
        name: str | None = None,
        consumer_id: str | None = None,
        process_func: Callable[[Any], Any] | None = None,
        validate_func: Callable[[Any], bool] | None = None,
        max_retries: int = 0,
        destination_collection: MutableSequence[Any] | None = None,
        source_queue: BoundedQueue | None = None,
        inter_item_delay: float = 0.0,
        item_callback: Callable[[Any], None] | None = None,
        thread_name: str | None = None,
        consumer_identifier: str | None = None,
        item_processor: Callable[[Any], Any] | None = None,
        item_validator: Callable[[Any], bool] | None = None,
        retry_attempts: int = 0,
    ) -> None:
        actual_dest = destination if destination is not None else destination_collection
        actual_queue = buffer if buffer is not None else source_queue
        actual_delay = delay_seconds if delay_seconds != 0.0 else (inter_item_delay if inter_item_delay != 0.0 else 0.0)
        actual_callback = on_item or item_callback
        actual_name = name or thread_name
        actual_consumer_id = consumer_id or consumer_identifier
        actual_processor = process_func or item_processor
        actual_validator = validate_func or item_validator
        actual_retries = max_retries if max_retries != 0 else retry_attempts
        
        if actual_dest is None or actual_queue is None:
            raise ValueError("destination and buffer/queue are required")
        super().__init__(name=actual_name or f"Consumer-{uuid.uuid4().hex[:8]}")
        self._destination_collection = actual_dest
        self._source_queue = actual_queue
        self._inter_item_delay = max(0.0, actual_delay)
        self._item_callback = actual_callback
        self._consumer_identifier = actual_consumer_id or self.name
        self._item_processor = actual_processor
        self._item_validator = actual_validator
        self._retry_attempts = actual_retries
        self._successful_items = 0
        self._failed_items = 0
        self._termination_signals_received = 0
        self._collection_lock = threading.Lock() if hasattr(actual_dest, '__lock__') else None
        self._has_seen_termination = False
        self._has_forwarded_termination = False
        
        self._source_queue.add_consumer(self._consumer_identifier)

    @property
    def consumer_id(self) -> str:
        return self._consumer_identifier
    
    @property
    def items_consumed(self) -> int:
        return self._successful_items
    
    @property
    def items_failed(self) -> int:
        return self._failed_items

    def run(self) -> None:
        try:
            while True:
                dequeued_element = self._source_queue.dequeue(consumer_identifier=self._consumer_identifier)

                if dequeued_element is TERMINATION_SIGNAL:
                    self._termination_signals_received += 1
                    if self._source_queue.are_all_producers_complete():
                        if self._source_queue.current_size == 0:
                            if not self._has_forwarded_termination:
                                self._has_forwarded_termination = True
                                active_consumer_count = self._source_queue.get_registered_consumer_count()
                                if active_consumer_count > 1:
                                    self._source_queue.enqueue(TERMINATION_SIGNAL, producer_identifier="coordinator")
                            break
                        else:
                            continue
                    else:
                        continue

                try:
                    if self._item_validator is not None:
                        if not self._item_validator(dequeued_element):
                            self._failed_items += 1
                            continue
                    
                    processed_element = dequeued_element
                    if self._item_processor is not None:
                        attempt = 0
                        while attempt <= self._retry_attempts:
                            try:
                                processed_element = self._item_processor(dequeued_element)
                                break
                            except Exception as e:
                                attempt += 1
                                if attempt > self._retry_attempts:
                                    self._failed_items += 1
                                    raise
                                time.sleep(0.1 * attempt)
                    
                    if self._collection_lock:
                        with self._collection_lock:
                            self._destination_collection.append(processed_element)
                    else:
                        self._destination_collection.append(processed_element)
                    
                    self._successful_items += 1
                    
                    if self._item_callback is not None:
                        self._item_callback(processed_element)

                except Exception as e:
                    self._failed_items += 1
                    continue

                if self._inter_item_delay:
                    time.sleep(self._inter_item_delay)
        finally:
            self._source_queue.remove_consumer(self._consumer_identifier)


Consumer = ItemConsumer
