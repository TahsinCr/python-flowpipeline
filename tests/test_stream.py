import asyncio
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from weakref import ref

from flowpipeline.stream import AsyncStream


async def numbers(count=5):
    for value in range(count):
        yield value


class StreamTests(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless(hasattr(asyncio, "eager_task_factory"), "requires Python 3.12+")
    async def test_eager_cleanup_cannot_reenter_its_stream(self):
        calls = []
        testcase = self

        class Source:
            def __aiter__(self):
                return numbers()

            async def aclose(self):
                calls.append("close")
                if len(calls) == 1:
                    with testcase.assertRaisesRegex(RuntimeError, "cannot await itself"):
                        await stream.aclose()

        stream = AsyncStream(Source())
        loop = asyncio.get_running_loop()
        factory = loop.get_task_factory()
        loop.set_task_factory(asyncio.eager_task_factory)
        try:
            await stream.aclose()
        finally:
            loop.set_task_factory(factory)
        self.assertEqual(calls, ["close"])

    def test_simultaneous_first_reads_can_only_bind_one_event_loop(self):
        rendezvous = threading.Barrier(2, timeout=3)
        reader = threading.local()

        class RacingStream(AsyncStream):
            def __getattribute__(self, name):
                value = super().__getattribute__(name)
                if name == "_loop" and not getattr(reader, "seen", False):
                    reader.seen = True
                    rendezvous.wait()
                return value

        stream = RacingStream(numbers())

        async def read():
            try:
                async with stream:
                    return await stream.__anext__()
            except RuntimeError as error:
                return str(error)

        with ThreadPoolExecutor(max_workers=2) as pool:
            reads = [pool.submit(lambda: asyncio.run(read())) for _ in range(2)]
            results = [attempt.result(timeout=5) for attempt in reads]

        self.assertCountEqual(results, [0, "AsyncStream belongs to a different event loop"])

    async def test_sync_primitive_transforms_skip_awaitable_detection(self):
        isawaitable = Mock()
        with patch(
            "flowpipeline._callbacks.inspect",
            SimpleNamespace(isawaitable=isawaitable),
        ):
            stream = (
                AsyncStream(numbers(3)).map(lambda value: value + 1).filter(lambda value: value > 1)
            )
            self.assertEqual([value async for value in stream], [2, 3])
        isawaitable.assert_not_called()

    async def test_lazy_sync_async_operators_and_final_partial_batch(self):
        calls = []

        async def mapper(value):
            calls.append(value)
            return value * 2

        async def predicate(value):
            return value % 4 == 0

        stream = AsyncStream(numbers()).map(mapper).filter(predicate).batch(2)
        self.assertEqual(calls, [])
        self.assertEqual([batch async for batch in stream], [(0, 4), (8,)])
        self.assertEqual(calls, list(range(5)))
        self.assertTrue(stream.closed)
        with self.assertRaises(RuntimeError):
            stream.__aiter__()
        stream = AsyncStream(numbers()).map(lambda value: value + 1).filter(lambda value: value > 1)
        self.assertEqual([item async for item in stream.batch(3, partial=False)], [(2, 3, 4)])

    async def test_close_can_retry_when_the_loop_rejects_cleanup_task(self):
        class Source:
            aclose = AsyncMock()

            def __aiter__(self):
                return numbers()

        source = Source()
        stream = AsyncStream(source)
        loop = asyncio.get_running_loop()
        with patch.object(loop, "create_task", side_effect=RuntimeError("task rejected")):
            with self.assertRaisesRegex(RuntimeError, "task rejected"):
                await stream.aclose()
        source.aclose.assert_not_awaited()
        await stream.aclose()
        source.aclose.assert_awaited_once()

    async def test_close_can_retry_after_cleanup_is_cancelled_before_start(self):
        class Source:
            aclose = AsyncMock()

            def __aiter__(self):
                return numbers()

        source = Source()
        stream = AsyncStream(source)
        loop = asyncio.get_running_loop()
        create = loop.create_task

        def cancel_before_start(coroutine, **kwargs):
            task = create(coroutine, **kwargs)
            task.cancel()
            return task

        with patch.object(loop, "create_task", side_effect=cancel_before_start):
            with self.assertRaises(asyncio.CancelledError):
                await stream.aclose()
        source.aclose.assert_not_awaited()
        await stream.aclose()
        source.aclose.assert_awaited_once()

    async def test_closed_stream_does_not_retain_finished_consumer_task(self):
        stream = AsyncStream(numbers())
        consumer = asyncio.create_task(stream.__anext__())
        self.assertEqual(await consumer, 0)
        retained = ref(consumer)
        del consumer
        await stream.aclose()
        await asyncio.sleep(0)
        self.assertIsNone(retained())

    async def test_started_cleanup_is_not_replayed_after_cancellation(self):
        class Source:
            aclose = AsyncMock(side_effect=asyncio.CancelledError)

            def __aiter__(self):
                return numbers()

        source = Source()
        stream = AsyncStream(source)
        for _ in range(2):
            with self.assertRaises(asyncio.CancelledError):
                await stream.aclose()
        source.aclose.assert_awaited_once()

    async def test_validation_and_unstarted_close_propagates_to_source(self):
        class Source:
            closed = False

            def __aiter__(self):
                return numbers()

            async def aclose(self):
                self.closed = True

        source = Source()
        stream = AsyncStream(source).map(lambda value: value).buffer(1)
        await stream.aclose()
        await stream.aclose()
        self.assertTrue(source.closed)
        for invalid in (0, -1, True, 0.5, float("inf")):
            with self.assertRaises(ValueError):
                AsyncStream(numbers()).buffer(invalid)
            with self.assertRaises(ValueError):
                AsyncStream(numbers()).batch(invalid)
        with self.assertRaises(TypeError):
            AsyncStream([])
        with self.assertRaises(TypeError):
            AsyncStream(numbers()).map(None)
        with self.assertRaises(TypeError):
            AsyncStream(numbers()).filter(None)
        with self.assertRaises(TypeError):
            AsyncStream(numbers()).batch(2, partial=1)

    async def test_full_buffer_has_backpressure_and_early_break_cleans_source(self):
        produced = []
        third, closed = asyncio.Event(), asyncio.Event()

        async def source():
            try:
                for value in range(100):
                    produced.append(value)
                    if value == 2:
                        third.set()
                    yield value
            finally:
                closed.set()

        stream = AsyncStream(source()).buffer(1)
        async with stream:
            async for value in stream:
                self.assertEqual(value, 0)
                await third.wait()
                self.assertEqual(produced, [0, 1, 2])
                break
        self.assertTrue(closed.is_set())
        self.assert_no_stream_tasks()

    async def test_producer_error_is_forwarded_after_queued_values(self):
        original = ValueError("source failed")

        async def source():
            yield 1
            yield 2
            raise original

        stream = AsyncStream(source()).buffer(1)
        seen = []
        with self.assertRaises(ValueError) as caught:
            async for item in stream:
                seen.append(item)
        self.assertIs(caught.exception, original)
        self.assertEqual(seen, [1, 2])
        self.assert_no_stream_tasks()

    async def test_source_error_is_preserved_when_close_fails(self):
        source_error = ValueError("source failed")
        cleanup_error = RuntimeError("source close failed")

        class Source:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise source_error

            async def aclose(self):
                raise cleanup_error

        stream = AsyncStream(Source())
        with self.assertRaises(ValueError) as caught:
            await stream.__anext__()
        self.assertIs(caught.exception, source_error)
        self.assertIs(caught.exception.__cause__, cleanup_error)

    async def test_natural_exhaustion_reports_close_failure(self):
        cleanup_error = RuntimeError("source close failed")

        class Source:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

            async def aclose(self):
                raise cleanup_error

        with self.assertRaises(RuntimeError) as caught:
            await AsyncStream(Source()).__anext__()
        self.assertIs(caught.exception, cleanup_error)

    async def test_cleanup_cancellation_is_not_masked_by_source_error(self):
        source_error = ValueError("source failed")
        cleanup_error = asyncio.CancelledError("source close cancelled")

        class Source:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise source_error

            async def aclose(self):
                raise cleanup_error

        with self.assertRaises(asyncio.CancelledError) as caught:
            await AsyncStream(Source()).__anext__()
        self.assertIs(caught.exception.__cause__, source_error)

    async def test_close_attempts_upstream_and_chains_both_failures(self):
        source_error = ValueError("stream close failed")
        upstream_error = OSError("upstream close failed")

        class Source:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

            async def aclose(self):
                raise source_error

        class Upstream:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

            async def aclose(self):
                raise upstream_error

        stream = AsyncStream(Source(), _upstream=AsyncStream(Upstream()))
        with self.assertRaises(ValueError) as caught:
            await stream.aclose()
        self.assertIs(caught.exception, source_error)
        self.assertIs(caught.exception.__cause__, upstream_error)

    async def test_source_owned_cancellation_propagates(self):
        async def source():
            raise asyncio.CancelledError
            yield 1

        with self.assertRaises(asyncio.CancelledError):
            async for _ in AsyncStream(source()).buffer(1):
                pass
        self.assert_no_stream_tasks()

    async def test_consumer_error_and_mapper_error_close_source(self):
        closed = asyncio.Event()

        async def source():
            try:
                yield 1
                yield 2
            finally:
                closed.set()

        stream = AsyncStream(source()).buffer(1)
        with self.assertRaises(ValueError):
            async with stream:
                async for _ in stream:
                    raise ValueError("consumer")
        self.assertTrue(closed.is_set())
        closed.clear()
        stream = AsyncStream(source()).map(lambda value: 1 / 0)
        with self.assertRaises(ZeroDivisionError):
            async for _ in stream:
                pass
        self.assertTrue(closed.is_set())
        self.assert_no_stream_tasks()

    async def test_repeated_cancel_waits_for_producer_cleanup(self):
        entered, cleaning, release, closed = (asyncio.Event() for _ in range(4))

        async def source():
            try:
                entered.set()
                await asyncio.Event().wait()
                yield 1
            finally:
                cleaning.set()
                await release.wait()
                closed.set()

        stream = AsyncStream(source()).buffer(1)

        async def consume():
            async with stream:
                async for _ in stream:
                    pass

        consumer = asyncio.create_task(consume())
        await entered.wait()
        consumer.cancel()
        await cleaning.wait()
        consumer.cancel()
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await consumer
        self.assertTrue(closed.is_set())
        self.assert_no_stream_tasks()

    async def test_external_close_of_pending_read_inside_context_does_not_deadlock(self):
        entered, closed = asyncio.Event(), asyncio.Event()

        async def source():
            try:
                entered.set()
                await asyncio.Event().wait()
                yield 1
            finally:
                closed.set()

        stream = AsyncStream(source()).buffer(1)

        async def consume():
            async with stream:
                async for _ in stream:
                    pass

        consumer = asyncio.create_task(consume())
        await entered.wait()
        await asyncio.wait_for(stream.aclose(), 1)
        with self.assertRaises(asyncio.CancelledError):
            await consumer
        self.assertTrue(closed.is_set())
        self.assert_no_stream_tasks()

    async def test_closing_source_cancels_a_pending_transformed_read(self):
        entered, closed = asyncio.Event(), asyncio.Event()

        async def source():
            try:
                entered.set()
                await asyncio.Event().wait()
                yield 1
            finally:
                closed.set()

        root = AsyncStream(source())
        stream = root.map(lambda value: value)
        reader = asyncio.create_task(stream.__anext__())
        await entered.wait()
        await asyncio.wait_for(root.aclose(), timeout=1)
        with self.assertRaises(asyncio.CancelledError):
            await reader
        self.assertTrue(root.closed)
        self.assertTrue(stream.closed)
        self.assertTrue(closed.is_set())
        self.assert_no_stream_tasks()

    async def test_map_preserves_upstream_anext_override(self):
        class DoubledStream(AsyncStream[int]):
            async def __anext__(self) -> int:
                return 2 * await super().__anext__()

        async def source():
            yield 3

        root = DoubledStream(source())
        async with root.map(lambda value: value + 1).filter(lambda value: value == 7) as stream:
            self.assertEqual(await stream.__anext__(), 7)

    async def test_concurrent_reads_are_rejected(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def source():
            entered.set()
            await release.wait()
            yield 1

        stream = AsyncStream(source())
        reader = asyncio.create_task(stream.__anext__())
        await entered.wait()
        with self.assertRaises(RuntimeError):
            await stream.__anext__()
        release.set()
        self.assertEqual(await reader, 1)
        await stream.aclose()

    async def test_one_task_owns_stream_even_between_source_reads(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def mapper(value):
            entered.set()
            await release.wait()
            return value

        source = AsyncStream(numbers())
        stream = source.map(mapper)
        reader = asyncio.create_task(stream.__anext__())
        await entered.wait()
        with self.assertRaisesRegex(RuntimeError, "one task"):
            await source.__anext__()
        release.set()
        self.assertEqual(await reader, 0)
        await stream.aclose()

    async def test_stream_rejects_reads_from_a_different_event_loop(self):
        stream = AsyncStream(numbers())
        self.assertEqual(await stream.__anext__(), 0)

        def read_from_another_loop():
            with self.assertRaisesRegex(RuntimeError, "different event loop"):
                asyncio.run(stream.__anext__())

        await asyncio.to_thread(read_from_another_loop)
        await stream.aclose()

    async def test_nested_buffers_close_without_producer_leaks(self):
        closed = asyncio.Event()

        async def source():
            try:
                for value in range(100):
                    yield value
            finally:
                closed.set()

        stream = AsyncStream(source()).buffer(1).map(lambda value: value).buffer(1)
        async with stream:
            async for value in stream:
                self.assertEqual(value, 0)
                break
        self.assertTrue(closed.is_set())
        self.assert_no_stream_tasks()

    async def test_active_reader_cannot_close_its_stream(self):
        source_closed = asyncio.Event()
        streams = {}

        async def source():
            try:
                yield 1
            finally:
                source_closed.set()

        async def close_from_mapper(value):
            await streams["terminal"].aclose()
            return value

        stream = AsyncStream(source()).map(close_from_mapper)
        streams["terminal"] = stream
        reader = asyncio.create_task(stream.__anext__())
        try:
            done, _ = await asyncio.wait({reader}, timeout=1.0)
            self.assertTrue(done, "closing the active stream reader deadlocked")
            with self.assertRaisesRegex(RuntimeError, "active read"):
                await reader
        finally:
            if stream._read_finished is not None:
                stream._read_finished.set()
            if not reader.done():
                reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

        self.assertTrue(stream.closed)
        self.assertTrue(source_closed.is_set())
        self.assert_no_stream_tasks()

    def assert_no_stream_tasks(self):
        self.assertEqual(
            [
                task.get_name()
                for task in asyncio.all_tasks()
                if task.get_name().startswith(("FlowPipelineStream", "FlowPipelineTimedBatch"))
                and not task.done()
            ],
            [],
        )

    async def test_prefetch_close_propagates_source_failure_with_a_full_pending_slot(self):
        for mode in ("buffer", "timed_batch"):
            with self.subTest(mode=mode):
                parked = asyncio.Event()
                producer = None
                failure = OSError("source finalizer failed")

                async def source():
                    nonlocal producer
                    try:
                        yield 1
                        if mode == "buffer":
                            yield 2
                        producer = asyncio.current_task()
                        parked.set()
                        await asyncio.Future()
                    finally:
                        raise failure

                root = AsyncStream(source())
                stream = root.buffer(1) if mode == "buffer" else root.batch_within(1, 60)
                self.assertEqual(await stream.__anext__(), 1 if mode == "buffer" else (1,))
                await asyncio.wait_for(parked.wait(), timeout=2)
                closing = asyncio.create_task(stream.aclose())
                try:
                    done, _ = await asyncio.wait({closing}, timeout=1)
                    self.assertIn(closing, done, "producer shutdown blocked on a full handoff")
                    with self.assertRaises(OSError) as caught:
                        await closing
                    self.assertIs(caught.exception, failure)
                finally:
                    if producer is not None and not producer.done():
                        producer.cancel()
                    await asyncio.gather(closing, return_exceptions=True)
                self.assert_no_stream_tasks()

    async def test_close_attempts_distinct_iterator_and_source_in_order(self):
        calls = []
        iterator_error = OSError("iterator close failed")
        source_error = RuntimeError("source close failed")

        class Iterator:
            def __aiter__(self):
                return self

            async def __anext__(self):
                return 1

            async def aclose(self):
                calls.append("iterator")
                raise iterator_error

        class Source:
            def __aiter__(self):
                return Iterator()

            async def aclose(self):
                calls.append("source")
                raise source_error

        stream = AsyncStream(Source())
        self.assertEqual(await stream.__anext__(), 1)
        with self.assertRaises(OSError) as caught:
            await stream.aclose()
        self.assertIs(caught.exception, iterator_error)
        self.assertIs(caught.exception.__cause__, source_error)
        self.assertEqual(calls, ["iterator", "source"])
