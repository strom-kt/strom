package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class ExecutionRegistryTest {
    @Test
    fun `run and await return the snapshots delivered to the registry`() =
        runTest {
            val registry = ExecutionRegistry()
            val pipeline = dag("export") { stage("fetch") { work {} } }
            val first = pipeline.run(registry)
            val handle = pipeline.start(this, registry)
            val second = handle.await()
            assertEquals(Status.COMPLETED, first.root.status)
            assertSame(first, registry.snapshot(first.id))
            assertSame(second, registry.snapshot(handle.id))
            assertSame(second, handle.await())
        }

    @Test
    fun `readers cannot mutate collections in a shared snapshot`() =
        runTest {
            val registry = ExecutionRegistry()
            val run = dag("export") {
                val items = channel<Int>("items", 0)
                stage("fetch") {
                    val output = to(items)
                    work { output.send(1) }
                }
                stage("save") {
                    val input = from(items)
                    work {
                        delay(10)
                        for (item in input) Unit
                    }
                }
            }.start(this, registry)
            testScheduler.runCurrent()
            val pending = run
                .snapshot()
                .root
                .child("fetch")
                .workerSnapshots
                .single()
                .pendingOperations
            assertEquals(Operation.SEND, pending.single().operation)
            val result = run.await()
            val channel = result.channel("items")
            val fetch = result.root.child("fetch")
            for (list in listOf(
                result.root.children,
                result.channels,
                fetch.workerSnapshots,
                channel.producers,
                channel.consumers,
                pending,
            )) {
                assertFailsWith<UnsupportedOperationException> { (list as MutableList<*>).clear() }
            }
            assertFailsWith<UnsupportedOperationException> { (fetch.emittedByChannel as MutableMap<*, *>).clear() }
            assertSame(result, registry.snapshot(run.id))
            assertEquals(
                1L,
                run
                    .snapshot()
                    .root
                    .child("fetch")
                    .emittedByChannel[channel.path],
            )
        }

    @Test
    fun `parallel executions are visible independently with retention disabled`() =
        runTest {
            val registry = ExecutionRegistry(retention = Duration.ZERO)
            val pipeline = dag("export") { stage("fetch") { work { awaitCancellation() } } }
            val a = pipeline.start(this, registry)
            val b = pipeline.start(this, registry)
            testScheduler.runCurrent()
            assertEquals(setOf(a.id, b.id), registry.runningSnapshots().map { it.id }.toSet())
            assertEquals(setOf(a.id, b.id), registry.summaries().map { it.id }.toSet())
            assertSame(pipeline.topology, registry.summary(a.id)?.topology)
            assertEquals(Status.RUNNING, registry.snapshot(a.id)?.root?.status)
            a.cancel()
            assertFailsWith<CancellationException> { a.await() }
            assertNull(registry.snapshot(a.id))
            assertNull(registry.summary(a.id))
            assertEquals(b.id, registry.runningSnapshots().single().id)
            b.cancel()
            assertFailsWith<CancellationException> { b.await() }
            assertTrue(registry.finishedSnapshots().isEmpty())
        }

    @Test
    fun `default history keeps the latest thousand completions`() =
        runTest {
            val registry = ExecutionRegistry()
            val pipeline = dag("fast") {}
            val first = pipeline.start(this, registry)
            first.await()
            repeat(1000) { pipeline.run(registry) }
            assertNull(registry.snapshot(first.id))
            assertEquals(1000, registry.finishedSnapshots().size)
        }

    @Test
    fun `retained failure messages are bounded without truncating the cause`() =
        runTest {
            val registry = ExecutionRegistry()
            val prefix = "x".repeat(1024)
            val message = prefix + "extra details"
            val pipeline = dag("export") { stage("fetch") { work { error(message) } } }
            val failure = assertFailsWith<DagExecutionException> { pipeline.run(registry) }
            assertEquals(
                prefix,
                registry
                    .finishedSnapshots()
                    .single()
                    .firstFailure
                    ?.message,
            )
            assertEquals(message, failure.cause?.message)
        }

    @Test
    fun `run queues failure before propagating it even without history`() =
        runTest {
            val registry = ExecutionRegistry(Duration.ZERO)
            val alerts = registry.subscribe("alerts")
            val pipeline = dag("export") { stage("fetch") { work { error("fetch failed") } } }
            withContext(Dispatchers.Default) {
                val failure = assertFailsWith<DagExecutionException> { pipeline.run(registry) }
                alerts.close()
                assertSame(failure.snapshot, alerts.drain().single())
                assertEquals(Status.FAILED, failure.snapshot.root.status)
            }
        }

    @Test
    fun `only the overflowing subscription fails after draining accepted events`() =
        runTest {
            val registry = ExecutionRegistry()
            val slow = registry.subscribe("audit", capacity = 1)
            val fast = registry.subscribe("metrics", capacity = 3)
            val pipeline = dag("fast") {}
            repeat(3) { pipeline.run(registry) }
            fast.close()
            val all = fast.drain()
            assertEquals(3, all.size)
            assertTrue(all.all { it.root.status == Status.COMPLETED })
            val reader = slow.iterator()
            assertTrue(reader.hasNext())
            assertSame(all.first(), reader.next())
            val failure = assertFailsWith<SubscriptionOverflowException> { reader.hasNext() }
            assertEquals("audit", failure.consumer)
            assertEquals(1, failure.capacity)
        }

    @Test
    fun `history evicts oldest first and expires at the retention boundary`() =
        runTest {
            val clock = TestTimeSource()
            val registry = ExecutionRegistry(5.seconds, 2, clock)
            val pipeline = dag("fast") { stage("done") { work {} } }
            val runs = List(3) {
                clock += 1.seconds
                pipeline.start(this, registry).also { it.await() }
            }
            assertNull(registry.snapshot(runs[0].id))
            assertEquals(runs.drop(1).map { it.id }, registry.finishedSnapshots().map { it.id })
            clock += 4.seconds
            val retained = registry.summaries().single()
            assertEquals(runs[2].id, retained.id)
            assertTrue(retained.isFinal)
            assertEquals(Status.COMPLETED, retained.status)
            assertNull(registry.snapshot(runs[1].id))
            assertEquals(runs[2].id, registry.finishedSnapshots().single().id)
            clock += 1.seconds
            assertTrue(registry.finishedSnapshots().isEmpty())
        }

    @Test
    fun `subscriptions share snapshots without replay and close independently`() =
        runTest {
            val registry = ExecutionRegistry()
            val pipeline = dag("fast") { stage("done") { work {} } }
            pipeline.run(registry)
            val first = registry.subscribe("one")
            val second = registry.subscribe("two")
            pipeline.run(registry)
            first.close()
            first.close()
            pipeline.run(registry)
            second.close()
            val both = second.drain()
            assertEquals(2, both.size)
            assertSame(first.drain().single(), both.first())
            assertSame(registry.finishedSnapshots().last(), both.last())
        }

    @Test
    fun `shutdown drains buffered events within a configurable deadline`() =
        runTest {
            val registry = ExecutionRegistry()
            val events = registry.subscribe("audit")
            val pipeline = dag("fast") {}
            repeat(2) { pipeline.run(registry) }
            val processed = mutableListOf<ExecutionSnapshot>()
            val reader = launch {
                for (event in events) {
                    delay(600)
                    processed.add(event)
                }
            }
            events.shutdown(reader, 1500.milliseconds)
            assertEquals(registry.finishedSnapshots(), processed)
            assertTrue(reader.isCompleted)
        }

    @Test
    fun `cancellation before or during shutdown still cancels the reader and drains the queue`() =
        runTest {
            for (alreadyCancelled in listOf(true, false)) {
                val registry = ExecutionRegistry()
                val events = registry.subscribe("audit")
                val reader = backgroundScope.launch { for (event in events) awaitCancellation() }
                repeat(3) { dag("fast") {}.run(registry) }
                testScheduler.runCurrent()
                var cancelled = false
                val caller = launch {
                    if (alreadyCancelled) cancel()
                    try {
                        events.shutdown(reader, 100.milliseconds)
                    } catch (failure: CancellationException) {
                        cancelled = true
                        throw failure
                    }
                }
                testScheduler.runCurrent()
                caller.cancel()
                caller.join()
                assertTrue(cancelled)
                assertTrue(reader.isCancelled)
                assertTrue(events.drain().isEmpty())
            }
        }

    @Test
    fun `shutdown rejects an unbounded wait before closing the subscription`() =
        runTest {
            val registry = ExecutionRegistry()
            val events = registry.subscribe("audit")
            val reader = launch {}.also { it.join() }
            assertFailsWith<IllegalArgumentException> { events.shutdown(reader, Duration.INFINITE) }
            dag("fast") {}.run(registry)
            events.close()
            assertEquals(1, events.drain().size)
        }

    @Test
    fun `shutdown reports abandoned events even if the reader already stopped`() =
        runTest {
            val registry = ExecutionRegistry()
            val events = registry.subscribe("audit")
            val reader = launch { for (event in events) break }
            repeat(3) { dag("fast") {}.run(registry) }
            reader.join()
            val failure = assertFailsWith<IllegalStateException> { events.shutdown(reader) }
            assertEquals("Event consumer audit stopped early; 2 queued events discarded", failure.message)
        }

    @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
    @Test
    fun `shutdown timeout discards only queued events and cancels the stuck reader`() =
        runTest {
            val registry = ExecutionRegistry()
            val events = registry.subscribe("audit")
            val reader = launch { for (event in events) awaitCancellation() }
            repeat(4) { dag("fast") {}.run(registry) }
            testScheduler.runCurrent()
            val start = testScheduler.currentTime
            val failure = assertFailsWith<ConsumerShutdownTimeoutException> { events.shutdown(reader) }
            assertEquals(1000L, testScheduler.currentTime - start)
            assertEquals("audit", failure.consumer)
            assertEquals(1.seconds, failure.timeout)
            assertEquals(3, failure.discarded)
            assertTrue(reader.isCancelled)
            assertTrue(events.drain().isEmpty())
        }

    @Test
    fun `failed execution reports the worker and completed queue cleanup before notification`() =
        runTest {
            val registry = ExecutionRegistry()
            val snapshots = registry.subscribe("failures")
            supervisorScope {
                val run = dag("outer") {
                    val q = channel<Int>("q", onUndelivered = { error("cleanup") })
                    dag("inner") {
                        stage("source") {
                            val output = to(q)
                            work {
                                output.send(1)
                                error("failed")
                            }
                        }
                    }
                    stage("sink") {
                        from(q)
                        work { awaitCancellation() }
                    }
                }.start(this, registry)
                val failure = assertFailsWith<DagExecutionException> { run.await() }
                assertSame(failure.snapshot, registry.snapshot(run.id))
                assertEquals("failed", failure.cause?.message)
                assertTrue("Cleanup failures: 1" in failure.message.orEmpty())
            }
            assertTrue(registry.runningSnapshots().isEmpty())
            snapshots.close()
            val final = snapshots.drain().single()
            val worker = final.root
                .child("inner")
                .child("source")
                .workerSnapshots
                .single()
            assertEquals("outer/inner/source/worker-1", worker.path.format())
            assertEquals(worker.path, final.firstFailure?.path)
            assertEquals(Status.FAILED, worker.status)
            assertEquals(1L, final.cleanupFailures.count)
            assertEquals(0L, final.channel("q").outstanding)
        }

    @Test
    fun `already cancelled scope still reports one terminal snapshot`() =
        runTest {
            val registry = ExecutionRegistry()
            val snapshots = registry.subscribe("cancelled")
            val scope = CoroutineScope(Job().apply { cancel() })
            val run = dag("test") { stage("never") { work { error("unexpected") } } }.start(scope, registry)
            assertFailsWith<CancellationException> { run.await() }
            assertTrue(registry.runningSnapshots().isEmpty())
            snapshots.close()
            assertEquals(
                Status.CANCELLED,
                snapshots
                    .drain()
                    .single()
                    .root
                    .child("never")
                    .workerSnapshots
                    .single()
                    .status,
            )
        }

    @Test
    fun `concurrent short executions deliver once even without polling`() =
        runTest {
            val registry = ExecutionRegistry()
            val events = registry.subscribe("metrics", capacity = 100)
            val gate = CompletableDeferred<Unit>()
            val pipeline = dag("fast") { stage("wait") { work { gate.await() } } }
            withContext(Dispatchers.Default) {
                val runs = List(100) { pipeline.start(this, registry) }
                gate.complete(Unit)
                runs.forEach { it.await() }
                events.close()
                val snapshots = events.drain()
                assertEquals(runs.size, snapshots.size)
                assertEquals(runs.map { it.id }.toSet(), snapshots.map { it.id }.toSet())
            }
        }

    private suspend fun CompletionSubscription.drain(): List<ExecutionSnapshot> =
        buildList {
            for (snapshot in this@drain) add(snapshot)
        }
}
