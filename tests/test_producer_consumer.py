import unittest

from producer_consumer.buffer import SENTINEL, SharedBuffer
from producer_consumer.consumer import Consumer
from producer_consumer.producer import Producer
from producer_consumer.runner import (
    analyze_transfer,
    format_analysis,
    run_pipeline,
    run_multi_pipeline,
)


class ProducerConsumerTests(unittest.TestCase):
    def test_all_items_transferred_in_order(self) -> None:
        source = list(range(1, 51))
        destination: list[int] = []
        buffer = SharedBuffer(maxsize=5)

        print("\n[TEST] checking that all items are transferred in order")
        print(f"source size={len(source)}, buffer_size={buffer.maxsize}")

        producer = Producer(source, buffer, delay_seconds=0.001)
        consumer = Consumer(destination, buffer, delay_seconds=0.001)

        producer.start()
        consumer.start()

        producer.join(timeout=5.0)
        consumer.join(timeout=5.0)

        self.assertFalse(producer.is_alive(), "Producer thread did not finish")
        self.assertFalse(consumer.is_alive(), "Consumer thread did not finish")

        self.assertEqual(source, destination)

    def test_produced_and_consumed_counts_match(self) -> None:
        source = list(range(100))
        destination: list[int] = []
        buffer = SharedBuffer(maxsize=10)

        print("\n[TEST] checking produced vs consumed counters")
        print(f"source size={len(source)}, buffer_size={buffer.maxsize}")

        producer = Producer(source, buffer, delay_seconds=0.0)
        consumer = Consumer(destination, buffer, delay_seconds=0.0)

        producer.start()
        consumer.start()

        producer.join(timeout=5.0)
        consumer.join(timeout=5.0)

        self.assertFalse(producer.is_alive())
        self.assertFalse(consumer.is_alive())

        self.assertEqual(len(source), buffer.produced_count)
        self.assertEqual(len(source), buffer.consumed_count)
        self.assertEqual(len(source), len(destination))

    def test_pipeline_finishes_without_deadlock(self) -> None:
        source = list(range(1, 100))
        destination: list[int] = []
        buffer = SharedBuffer(maxsize=3)

        print("\n[TEST] checking that producer and consumer do not deadlock")
        print(f"source size={len(source)}, buffer_size={buffer.maxsize}")

        producer = Producer(source, buffer, delay_seconds=0.002)
        consumer = Consumer(destination, buffer, delay_seconds=0.002)

        producer.start()
        consumer.start()

        producer.join(timeout=5.0)
        consumer.join(timeout=5.0)

        self.assertFalse(
            producer.is_alive() or consumer.is_alive(),
            "Producer/consumer appear to be deadlocked",
        )

        self.assertEqual(source, destination)

    def test_various_buffer_sizes_and_source_sizes(self) -> None:
        for buffer_size in (1, 2, 5, 10):
            for source_size in (0, 1, 10, 50):
                with self.subTest(buffer_size=buffer_size, source_size=source_size):
                    source = list(range(source_size))
                    print(
                        f"\n[TEST] pipeline with buffer_size={buffer_size}, "
                        f"source_size={source_size}"
                    )
                    destination, analysis = run_pipeline(
                        source=source,
                        buffer_size=buffer_size,
                        producer_delay=0.0,
                        consumer_delay=0.0,
                    )

                    self.assertEqual(source, destination)
                    self.assertTrue(analysis["all_transferred"])
                    self.assertTrue(analysis["order_preserved"])

    def test_analyze_transfer_all_transferred(self) -> None:
        source = [1, 2, 3, 4]
        destination = [1, 2, 3, 4]
        analysis = analyze_transfer(source, destination, duration_seconds=0.5)

        print("\n[TEST] analyze_transfer when everything went fine")
        print(f"analysis result: {analysis}")

        self.assertEqual(4, analysis["source_count"])
        self.assertEqual(4, analysis["destination_count"])
        self.assertTrue(analysis["all_transferred"])
        self.assertTrue(analysis["order_preserved"])
        self.assertGreater(analysis["throughput_items_per_second"], 0)

    def test_analyze_transfer_detects_mismatch(self) -> None:
        source = [1, 2, 3, 4]
        destination = [1, 2, 4]
        analysis = analyze_transfer(source, destination, duration_seconds=1.0)

        print("\n[TEST] analyze_transfer when there is a mismatch")
        print(f"analysis result: {analysis}")

        self.assertEqual(4, analysis["source_count"])
        self.assertEqual(3, analysis["destination_count"])
        self.assertFalse(analysis["all_transferred"])
        self.assertFalse(analysis["order_preserved"])

    def test_format_analysis_contains_key_fields(self) -> None:
        analysis = {
            "source_count": 5,
            "destination_count": 5,
            "all_transferred": True,
            "order_preserved": True,
            "duration_seconds": 0.25,
            "throughput_items_per_second": 20.0,
            "producer_duration_seconds": 0.20,
            "consumer_duration_seconds": 0.22,
            "overlap_seconds": 0.20,
        }

        text = format_analysis(analysis)

        self.assertIn("Started with 5 item(s) in the source.", text)
        self.assertIn("5 item(s) ended up in the destination.", text)
        self.assertIn("Every item made it across and the order was preserved.", text)
        self.assertIn("The transfer took", text)
        self.assertIn("Effective throughput was roughly", text)

    def test_multiple_producers_single_consumer(self) -> None:
        """Test multiple producers with a single consumer."""
        print("\n[TEST] Multiple producers, single consumer")
        
        source1 = list(range(1, 26))
        source2 = list(range(26, 51))
        sources = [source1, source2]
        destination: list[int] = []
        buffer = SharedBuffer(maxsize=10)

        producer1 = Producer(source1, buffer, delay_seconds=0.001, producer_id="p1")
        producer2 = Producer(source2, buffer, delay_seconds=0.001, producer_id="p2")
        consumer = Consumer(destination, buffer, delay_seconds=0.001)

        producer1.start()
        producer2.start()
        consumer.start()

        producer1.join(timeout=10.0)
        producer2.join(timeout=10.0)
        consumer.join(timeout=10.0)

        self.assertFalse(producer1.is_alive())
        self.assertFalse(producer2.is_alive())
        self.assertFalse(consumer.is_alive())

        expected_items = set(source1 + source2)
        actual_items = set(destination)
        self.assertEqual(expected_items, actual_items)
        self.assertEqual(len(source1) + len(source2), len(destination))

    def test_single_producer_multiple_consumers(self) -> None:
        """Test single producer with multiple consumers."""
        print("\n[TEST] Single producer, multiple consumers")
        
        source = list(range(1, 51))
        destination1: list[int] = []
        destination2: list[int] = []
        buffer = SharedBuffer(maxsize=10)

        producer = Producer(source, buffer, delay_seconds=0.001)
        consumer1 = Consumer(destination1, buffer, delay_seconds=0.001, consumer_id="c1")
        consumer2 = Consumer(destination2, buffer, delay_seconds=0.001, consumer_id="c2")

        producer.start()
        consumer1.start()
        consumer2.start()

        producer.join(timeout=10.0)
        consumer1.join(timeout=10.0)
        consumer2.join(timeout=10.0)

        self.assertFalse(producer.is_alive())
        self.assertFalse(consumer1.is_alive())
        self.assertFalse(consumer2.is_alive())

        all_consumed = destination1 + destination2
        self.assertEqual(len(source), len(all_consumed))
        self.assertEqual(set(source), set(all_consumed))

    def test_multiple_producers_multiple_consumers(self) -> None:
        """Test multiple producers with multiple consumers."""
        print("\n[TEST] Multiple producers, multiple consumers")
        
        source1 = list(range(1, 21))
        source2 = list(range(21, 41))
        sources = [source1, source2]
        destination: list[int] = []
        buffer = SharedBuffer(maxsize=5)

        producer1 = Producer(source1, buffer, delay_seconds=0.001, producer_id="p1")
        producer2 = Producer(source2, buffer, delay_seconds=0.001, producer_id="p2")
        consumer1 = Consumer(destination, buffer, delay_seconds=0.001, consumer_id="c1")
        consumer2 = Consumer(destination, buffer, delay_seconds=0.001, consumer_id="c2")

        producer1.start()
        producer2.start()
        consumer1.start()
        consumer2.start()

        producer1.join(timeout=10.0)
        producer2.join(timeout=10.0)
        consumer1.join(timeout=10.0)
        consumer2.join(timeout=10.0)

        self.assertFalse(producer1.is_alive())
        self.assertFalse(producer2.is_alive())
        self.assertFalse(consumer1.is_alive())
        self.assertFalse(consumer2.is_alive())

        expected_items = set(source1 + source2)
        actual_items = set(destination)
        self.assertEqual(expected_items, actual_items)
        self.assertEqual(len(source1) + len(source2), len(destination))

    def test_run_multi_pipeline(self) -> None:
        """Test the run_multi_pipeline function."""
        print("\n[TEST] run_multi_pipeline function")
        
        source1 = list(range(1, 11))
        source2 = list(range(11, 21))
        sources = [source1, source2]

        destination, analysis = run_multi_pipeline(
            sources=sources,
            num_consumers=2,
            buffer_size=5,
            producer_delay=0.0,
            consumer_delay=0.0,
        )

        expected_items = set(source1 + source2)
        actual_items = set(destination)
        self.assertEqual(expected_items, actual_items)
        self.assertEqual(analysis["num_producers"], 2)
        self.assertEqual(analysis["num_consumers"], 2)
        self.assertIn("producer_stats", analysis)
        self.assertIn("consumer_stats", analysis)

    def test_priority_queue(self) -> None:
        """Test priority queue functionality."""
        print("\n[TEST] Priority queue")
        
        buffer = SharedBuffer(maxsize=10, use_priority=True)
        destination: list[int] = []
        
        producer = Producer(
            [1, 2, 3],
            buffer,
            delay_seconds=0.0,
            producer_id="p1",
        )
        consumer = Consumer(destination, buffer, delay_seconds=0.0)

        buffer.put(1, producer_id="p1", priority=1)
        buffer.put(2, producer_id="p1", priority=3)
        buffer.put(3, producer_id="p1", priority=2)
        buffer.put(SENTINEL, producer_id="p1")

        consumer.start()
        consumer.join(timeout=5.0)

        self.assertEqual(len(destination), 3)
        self.assertEqual(set(destination), {1, 2, 3})

    def test_producer_consumer_statistics(self) -> None:
        """Test per-producer and per-consumer statistics."""
        print("\n[TEST] Producer/consumer statistics")
        
        source1 = list(range(1, 11))
        source2 = list(range(11, 21))
        buffer = SharedBuffer(maxsize=10)
        destination: list[int] = []

        producer1 = Producer(source1, buffer, delay_seconds=0.0, producer_id="p1")
        producer2 = Producer(source2, buffer, delay_seconds=0.0, producer_id="p2")
        consumer1 = Consumer(destination, buffer, delay_seconds=0.0, consumer_id="c1")
        consumer2 = Consumer(destination, buffer, delay_seconds=0.0, consumer_id="c2")

        producer1.start()
        producer2.start()
        consumer1.start()
        consumer2.start()

        producer1.join(timeout=10.0)
        producer2.join(timeout=10.0)
        consumer1.join(timeout=10.0)
        consumer2.join(timeout=10.0)

        self.assertEqual(buffer.get_producer_stats("p1"), len(source1))
        self.assertEqual(buffer.get_producer_stats("p2"), len(source2))
        
        consumer_stats = buffer.get_all_consumer_stats()
        total_consumed = sum(consumer_stats.values())
        self.assertEqual(total_consumed, len(source1) + len(source2))

    def test_buffer_all_producers_done(self) -> None:
        """Test the all_producers_done method."""
        print("\n[TEST] all_producers_done method")
        
        buffer = SharedBuffer(maxsize=10)
        
        buffer.register_producer("p1")
        buffer.register_producer("p2")
        
        self.assertFalse(buffer.all_producers_done())
        
        buffer.put(SENTINEL, producer_id="p1")
        self.assertFalse(buffer.all_producers_done())
        
        buffer.put(SENTINEL, producer_id="p2")
        self.assertTrue(buffer.all_producers_done())


if __name__ == "__main__":
    unittest.main()
