"""
Producer thread implementation for reading from source and enqueuing to buffer.

Provides support for multiple concurrent producers with priority handling,
error recovery, transformation, and filtering capabilities.
"""

from __future__ import annotations

import threading
import time
import uuid
from typing import Any, Callable, Iterable

from .buffer import TERMINATION_SIGNAL, BoundedQueue


class ItemProducer(threading.Thread):
    """
    Producer thread that reads from a source and enqueues items to a shared queue.
    
    Supports transformation, filtering, priority assignment, error recovery with retry,
    and automatic termination signaling.
    """

    def __init__(
        self,
        source: Iterable[Any],
        buffer: BoundedQueue,
        delay_seconds: float = 0.0,
        on_item: Callable[[Any], None] | None = None,
        name: str | None = None,
        producer_id: str | None = None,
        priority: int = 0,
        transform: Callable[[Any], Any] | None = None,
        filter_func: Callable[[Any], bool] | None = None,
        max_retries: int = 0,
        source_data: Iterable[Any] | None = None,
        target_queue: BoundedQueue | None = None,
        inter_item_delay: float = 0.0,
        item_callback: Callable[[Any], None] | None = None,
        thread_name: str | None = None,
        producer_identifier: str | None = None,
        default_priority: int = 0,
        item_transformer: Callable[[Any], Any] | None = None,
        item_filter: Callable[[Any], bool] | None = None,
        retry_attempts: int = 0,
    ) -> None:
        actual_source = source if source is not None else source_data
        actual_queue = buffer if buffer is not None else target_queue
        actual_delay = delay_seconds if delay_seconds != 0.0 else (inter_item_delay if inter_item_delay != 0.0 else 0.0)
        actual_callback = on_item or item_callback
        actual_name = name or thread_name
        actual_producer_id = producer_id or producer_identifier
        actual_priority = priority if priority != 0 else default_priority
        actual_transformer = transform or item_transformer
        actual_filter = filter_func or item_filter
        actual_retries = max_retries if max_retries != 0 else retry_attempts
        
        if actual_source is None or actual_queue is None:
            raise ValueError("source and buffer/queue are required")
        super().__init__(name=actual_name or f"Producer-{uuid.uuid4().hex[:8]}")
        self._source_data = actual_source
        self._target_queue = actual_queue
        self._inter_item_delay = max(0.0, actual_delay)
        self._item_callback = actual_callback
        self._producer_identifier = actual_producer_id or self.name
        self._default_priority = actual_priority
        self._item_transformer = actual_transformer
        self._item_filter = actual_filter
        self._retry_attempts = actual_retries
        self._successful_items = 0
        self._failed_items = 0
        
        self._target_queue.add_producer(self._producer_identifier)

    @property
    def producer_id(self) -> str:
        return self._producer_identifier
    
    @property
    def items_produced(self) -> int:
        return self._successful_items
    
    @property
    def items_failed(self) -> int:
        return self._failed_items

    def run(self) -> None:
        try:
            for source_element in self._source_data:
                if self._inter_item_delay:
                    time.sleep(self._inter_item_delay)
                
                transformed_element = source_element
                if self._item_transformer is not None:
                    try:
                        transformed_element = self._item_transformer(source_element)
                    except Exception as e:
                        self._failed_items += 1
                        self._target_queue.record_failure(
                            source_element,
                            self._producer_identifier,
                            f"Transformation failed: {str(e)}"
                        )
                        continue
                
                if self._item_filter is not None:
                    try:
                        if not self._item_filter(transformed_element):
                            continue
                    except Exception as e:
                        self._failed_items += 1
                        self._target_queue.record_failure(
                            source_element,
                            self._producer_identifier,
                            f"Filtering failed: {str(e)}"
                        )
                        continue
                
                attempt = 0
                while attempt <= self._retry_attempts:
                    try:
                        self._target_queue.enqueue(
                            transformed_element,
                            producer_identifier=self._producer_identifier,
                            element_priority=self._default_priority,
                        )
                        self._successful_items += 1
                        if self._item_callback is not None:
                            self._item_callback(transformed_element)
                        break
                    except Exception as e:
                        attempt += 1
                        if attempt > self._retry_attempts:
                            self._failed_items += 1
                            self._target_queue.record_failure(
                                transformed_element,
                                self._producer_identifier,
                                f"Enqueue failed after {self._retry_attempts} attempts: {str(e)}"
                            )
                        else:
                            time.sleep(0.1 * attempt)
        finally:
            self._target_queue.enqueue(TERMINATION_SIGNAL, producer_identifier=self._producer_identifier)
            self._target_queue.remove_producer(self._producer_identifier)


Producer = ItemProducer
