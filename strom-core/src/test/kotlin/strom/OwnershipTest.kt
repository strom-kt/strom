package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.io.IOException
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OwnershipTest {
    @Test
    fun `cancellation stops a consumer before the next buffered item`() =
        runTest {
            val processed = mutableListOf<Int>()
            val released = mutableListOf<Int>()
            val full = CompletableDeferred<Unit>()
            lateinit var execution: DagExecution
            execution = dag("export") {
                val items = channel<Int>("items", capacity = 3) { released.add(it) }
                stage("produce") {
                    val output = to(items)
                    work {
                        for (item in 1..3) output.send(item)
                        full.complete(Unit)
                    }
                }
                stage("consume") {
                    val input = from(items)
                    work {
                        full.await()
                        for (item in input) {
                            processed.add(item)
                            execution.cancel()
                        }
                    }
                }
            }.start(this)
            assertFailsWith<CancellationException> { execution.await() }
            assertEquals(listOf(1), processed)
            assertEquals(listOf(2, 3), released.sorted())
            assertEquals(1L, execution.snapshot().channel("items").received)
        }

    @Test
    fun `a cancelled send releases the item without filling an available slot`() =
        runTest {
            val released = mutableListOf<Int>()
            lateinit var execution: DagExecution
            execution = dag("export") {
                val items = channel<Int>("items", capacity = 1) { released.add(it) }
                stage("produce") {
                    val output = to(items)
                    work {
                        execution.cancel()
                        output.send(42)
                    }
                }
                stage("consume") {
                    from(items)
                    work { awaitCancellation() }
                }
            }.start(this)
            assertFailsWith<CancellationException> { execution.await() }
            val snapshot = execution.snapshot()
            assertNull(snapshot.firstFailure)
            assertEquals(0L, snapshot.channel("items").sent)
            assertEquals(0L, snapshot.channel("items").outstanding)
            assertEquals(listOf(42), released)
        }

    @Test
    fun `cleanup distinguishes a channel and stage with the same name without changing lookups`() =
        runTest {
            val run = dag("export") {
                dag("catalog") {
                    val items = channel<Int>("fetch") { error("close") }
                    stage("fetch") {
                        val output = to(items)
                        Stage {
                            onCleanup { error("close") }
                            work { output.send(1) }
                        }
                    }
                    stage("wait") {
                        from(items)
                        work { awaitCancellation() }
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            run.cancel()
            assertFailsWith<CancellationException> { run.await() }
            val snapshot = run.snapshot()
            val channelPath = snapshot.channel("catalog/fetch").path
            val stagePath = snapshot.root
                .child("catalog")
                .child("fetch")
                .path
            assertEquals("export/catalog/fetch", channelPath.format())
            assertEquals("export/catalog/fetch", stagePath.format())
            assertNotEquals(channelPath, stagePath)
            assertEquals(PathSegment(NodeType.CHANNEL, "fetch"), channelPath.last)
            assertEquals(PathSegment(NodeType.STAGE, "fetch"), stagePath.last)
            assertEquals(channelPath.parent, stagePath.parent)
            val paths = listOf("dag:export/dag:catalog/stage:fetch", "dag:export/dag:catalog/channel:fetch")
            assertEquals(listOf(stagePath, channelPath), snapshot.cleanupFailures.entries.map { it.path })
            assertEquals(paths, snapshot.cleanupFailures.entries.map { it.path.format(includeTypes = true) })
            assertEquals(1L, snapshot.cleanup.callbacks)
            assertEquals(1L, snapshot.cleanup.undelivered)
            assertTrue(snapshot.cleanup.totalNanos > 0)
            assertTrue(paths.all { it in snapshot.format() })
        }

    private class BrokenMessage : Exception() {
        override val message: String get() = error("cannot render message")
    }

    @Test
    fun `unreadable exception messages cannot stop cleanup or hide the worker failure`() =
        runTest {
            val released = mutableListOf<Int>()
            val failure = assertFailsWith<DagExecutionException> {
                dag("export") {
                    val items = channel<Int>("items") {
                        released.add(it)
                        throw BrokenMessage()
                    }
                    stage("produce") { Generate(1..3, to(items)) }
                    stage("consume") {
                        from(items)
                        work {
                            onCleanup { throw BrokenMessage() }
                            throw BrokenMessage()
                        }
                    }
                }.run()
            }
            assertTrue(failure.cause is BrokenMessage)
            val first = assertNotNull(failure.snapshot.firstFailure)
            assertEquals("export/consume/worker-1", first.path.format())
            assertNull(first.message)
            assertEquals(listOf(1, 2, 3), released.sorted())
            val cleanup = failure.snapshot.cleanupFailures
            assertEquals(4L, cleanup.count)
            assertEquals(3, cleanup.entries.count { it.path == failure.snapshot.channel("items").path })
            assertTrue(cleanup.entries.all { it.message == null && it.exceptionType == BrokenMessage::class.java.name })
        }

    @Test
    fun `a discarded batch attempts every release and attributes each failure to its channel`() =
        runTest {
            val released = mutableListOf<Int>()
            val execution = dag("export") {
                val batches = channel<List<Int>>("batches") { batch ->
                    for (item in batch) {
                        attempt {
                            delay(1)
                            released.add(item)
                            if (item != 2) throw IOException("release $item")
                        }
                    }
                }
                stage("produce") {
                    val output = to(batches)
                    work { output.send(listOf(1, 2, 3)) }
                }
                stage("wait") {
                    from(batches)
                    work { awaitCancellation() }
                }
            }.start(this)
            testScheduler.runCurrent()
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            assertEquals(listOf(1, 2, 3), released)
            val cleanup = execution.snapshot().cleanupFailures
            assertEquals(2L, cleanup.count)
            assertEquals(listOf("release 1", "release 3"), cleanup.entries.map { it.message })
            assertTrue(cleanup.entries.all { it.path == execution.snapshot().channel("batches").path })
        }

    @Test
    fun `cancelling during a release preserves in-flight and queued items across dispatchers`() =
        runTest {
            val started = CompletableDeferred<Unit>()
            val resume = CompletableDeferred<Unit>()
            val released = ConcurrentLinkedQueue<Int>()
            val run = dag("export") {
                val items = channel<Int>("items", capacity = 0, cleanupWorkers = 3) { item ->
                    withContext(Dispatchers.IO) {
                        started.complete(Unit)
                        resume.await()
                        released.add(item)
                    }
                }
                stage("produce") {
                    val output = to(items)
                    work {
                        for (item in 1..30) withTimeoutOrNull(1) { output.send(item) }
                    }
                }
                stage("wait") {
                    from(items)
                    work { awaitCancellation() }
                }
            }.start(this)
            testScheduler.advanceUntilIdle()
            started.await()
            run.cancel()
            resume.complete(Unit)
            assertFailsWith<CancellationException> { run.await() }
            assertEquals((1..30).toList(), released.sorted())
            val cleanup = run.snapshot().cleanupFailures
            assertEquals(0L, cleanup.count)
            assertTrue(cleanup.entries.isEmpty())
            assertNull(cleanup.fatal)
        }

    @Test
    fun `a full channel suspends sends and cancellation drains with bounded concurrency before DAG cleanup`() =
        runTest {
            val released = mutableListOf<Int>()
            var active = 0
            var peak = 0
            var releasedAtClose = -1
            val run = dag("export") {
                dag("nested") {
                    resource { onCleanup { releasedAtClose = released.size } }
                    val items = channel<Int>("items", capacity = 5, cleanupWorkers = 2) { item ->
                        active++
                        peak = maxOf(peak, active)
                        delay(10)
                        active--
                        released.add(item)
                        if (item % 2 == 0) throw IOException("release $item")
                    }
                    stage("produce") { Generate(1..7, to(items)) }
                    stage("wait") {
                        from(items)
                        work { awaitCancellation() }
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            assertEquals(1, run.snapshot().channel("nested/items").pendingSends)
            assertEquals(0, peak)
            run.cancel()
            testScheduler.runCurrent()
            val draining = run.snapshot().channel("nested/items")
            assertEquals(ChannelStatus.CANCELLED, draining.status)
            assertEquals(0L, draining.outstanding)
            assertEquals(2, active)
            assertEquals(6L, draining.pendingCleanup)
            assertFailsWith<CancellationException> { run.await() }
            assertEquals(0L, run.snapshot().channel("nested/items").pendingCleanup)
            assertEquals(2, peak)
            assertEquals(6, releasedAtClose)
            assertEquals((1..6).toList(), released.sorted())
            val cleanup = run.snapshot().cleanupFailures
            assertEquals(3L, cleanup.count)
            assertTrue(cleanup.entries.all { it.path == run.snapshot().channel("nested/items").path })
        }

    @Test
    fun `default cleanup starts during processing and finishes serially before successful return`() =
        runTest {
            val events = mutableListOf<String>()
            val snapshot = dag("export") {
                val items = channel<Int>("items", capacity = 0) { item ->
                    events.add("start $item")
                    delay(50)
                    events.add("end $item")
                }
                stage("produce") {
                    val output = to(items)
                    work { for (item in 1..2) withTimeoutOrNull(10) { output.send(item) } }
                }
                stage("consume") {
                    val input = from(items)
                    work {
                        delay(30)
                        for (item in input) error("unexpected $item")
                        events.add("drained")
                    }
                }
            }.run()
            assertEquals(Status.COMPLETED, snapshot.root.status)
            assertEquals(listOf("start 1", "drained", "end 1", "start 2", "end 2"), events)
        }

    @Test
    fun `a full deferred error history keeps the fatal cleanup that cancels the run`() =
        runTest {
            val pipeline = dag("export") {
                val items = channel<Int>("items", capacity = 0) { throw InternalError("release $it") }
                stage("produce") {
                    val output = to(items)
                    work {
                        onCleanup { throw InternalError("close") }
                        for (item in 1..20) withTimeoutOrNull(10) { output.send(item) }
                    }
                }
                stage("wait") {
                    from(items)
                    work { awaitCancellation() }
                }
            }
            val failure = assertFailsWith<InternalError> { pipeline.run() }
            assertEquals("close", failure.message)
            val suppressed = generateSequence<Throwable>(failure) { it.cause }.flatMap { it.suppressed.asSequence() }
            assertEquals((1..9).map { "release $it" }, suppressed.map { it.message }.toList())
        }

    @Test
    fun `a fatal release on a suspended send reaches await after other items are released`() =
        runTest {
            supervisorScope {
                val released = mutableListOf<Int>()
                val execution = dag("export") {
                    val items = channel<Int>("items", 1) {
                        released.add(it)
                        if (it == 2) throw InternalError("suspended release")
                    }
                    stage("produce") { Generate(1..2, to(items)) }
                    stage("wait") {
                        from(items)
                        work { awaitCancellation() }
                    }
                }.start(this)
                testScheduler.runCurrent()
                assertEquals(1, execution.snapshot().channel("items").pendingSends)
                execution.cancel()
                val failure = assertFailsWith<InternalError> { execution.await() }
                assertEquals("suspended release", failure.message)
                assertEquals(listOf(1, 2), released.sorted())
                assertEquals(Status.FAILED, execution.snapshot().root.status)
                assertEquals(0L, execution.snapshot().cleanupFailures.count)
                val fatal = assertNotNull(execution.snapshot().cleanupFailures.fatal)
                assertEquals("dag:export/channel:items", fatal.path.format(includeTypes = true))
                assertEquals(InternalError::class.java.name, fatal.exceptionType)
                assertEquals(failure.message, fatal.message)
            }
        }

    @Test
    fun `subscribers see the first fatal cleanup error alongside later ordinary failures`() =
        runTest {
            val registry = ExecutionRegistry()
            val alerts = registry.subscribe("alerts")
            val pipeline = dag("export") {
                val items = channel<Int>("items", capacity = 0) {
                    if (it == 2) throw IOException("ordinary")
                    attempt { throw InternalError("fatal $it") }
                }
                stage("produce") {
                    val output = to(items)
                    work { for (item in 1..3) withTimeoutOrNull(10) { output.send(item) } }
                }
                stage("wait") {
                    val input = from(items)
                    work {
                        delay(100)
                        for (item in input) error("unexpected $item")
                    }
                }
            }
            val failure = assertFailsWith<InternalError> { pipeline.run(registry) }
            alerts.close()
            val iterator = alerts.iterator()
            assertTrue(iterator.hasNext())
            val snapshot = iterator.next()
            assertEquals(Status.FAILED, snapshot.root.status)
            assertNull(snapshot.firstFailure)
            assertEquals(1L, snapshot.cleanupFailures.count)
            assertEquals("ordinary", snapshot.cleanupFailures.first?.message)
            val fatal = assertNotNull(snapshot.cleanupFailures.fatal)
            assertEquals("fatal 1", failure.message)
            assertEquals(failure.message, fatal.message)
            assertTrue(fatal.occurredAt <= snapshot.capturedAt)
            val summary = snapshot.format()
            assertTrue("dag:export/channel:items  java.io.IOException: ordinary" in summary)
            assertTrue("dag:export/channel:items  java.lang.InternalError: fatal 1" in summary)
        }

    @Test
    fun `JVM errors escape cleanup for buffered and reserved items`() =
        runTest {
            for (reserve in listOf(false, true)) {
                supervisorScope {
                    val execution = dag("export") {
                        val items = channel<Int>("items") { throw InternalError("fatal release") }
                        stage("produce") { Generate(1..1, to(items)) }
                        stage("wait") {
                            val input = from(items)
                            work {
                                if (reserve) assertTrue(input.iterator().hasNext())
                                awaitCancellation()
                            }
                        }
                    }.start(this)
                    testScheduler.runCurrent()
                    execution.cancel()
                    val failure = assertFailsWith<InternalError> { execution.await() }
                    assertEquals("fatal release", failure.message)
                    assertEquals(0L, execution.snapshot().cleanupFailures.count)
                }
            }
        }

    @Test
    fun `throwing callbacks cannot strand reserved items or other queues`() =
        runTest {
            val attempts = mutableListOf<Int>()
            val execution = dag("export") {
                val a = channel<Int>("a") {
                    attempts.add(it)
                    throw IOException("release failed")
                }
                val b = channel<Int>("b") { attempts.add(it) }
                stage("first") { Generate(1..4, to(a)) }
                stage("second") { Generate(5..8, to(b)) }
                stage("wait") {
                    val input = from(a)
                    from(b)
                    work {
                        repeat(2) { assertTrue(input.iterator().hasNext()) }
                        awaitCancellation()
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            assertEquals((1..8).toList(), attempts.sorted())
            val snapshot = execution.snapshot()
            assertTrue(snapshot.channels.all { it.status == ChannelStatus.CANCELLED && it.outstanding == 0L })
            assertNull(snapshot.firstFailure)
            assertEquals(Status.CANCELLED, snapshot.root.status)
            assertEquals(4L, snapshot.cleanupFailures.count)
            assertEquals(List(4) { "dag:export/channel:a" }, snapshot.cleanupFailures.entries.map { it.path.format(includeTypes = true) })
            val first = assertNotNull(snapshot.cleanupFailures.first)
            assertEquals("dag:export/channel:a", first.path.format(includeTypes = true))
            assertEquals(IOException::class.java.name, first.exceptionType)
            assertEquals("release failed", first.message)
        }

    @Test
    fun `a handled send timeout can report cleanup failure without failing the run`() =
        runTest {
            val execution = dag("export") {
                dag("nested") {
                    val items = channel<Int>("items", capacity = 0) { error("release $it") }
                    stage("produce") {
                        val output = to(items)
                        work { withTimeoutOrNull(10) { output.send(1) } }
                    }
                    stage("consume") {
                        val input = from(items)
                        work {
                            delay(20)
                            for (item in input) error("unexpected $item")
                        }
                    }
                }
            }.start(this)
            execution.await()
            val snapshot = execution.snapshot()
            assertEquals(Status.COMPLETED, snapshot.root.status)
            assertNull(snapshot.firstFailure)
            assertEquals(1L, snapshot.cleanupFailures.count)
            assertEquals(
                "dag:export/dag:nested/channel:items",
                snapshot.cleanupFailures.first
                    ?.path
                    ?.format(includeTypes = true),
            )
        }

    @Test
    fun `cancellation leaves delivered items to the consumer and queued and pending sends to Strom`() =
        runTest {
            val released = mutableListOf<Int>()
            val releasedByConsumer = mutableListOf<Int>()
            val execution = dag("export") {
                val items = channel<Int>("items", capacity = 1) { released.add(it) }
                stage("produce") { Generate(1..4, to(items)) }
                stage("consume") {
                    val input = from(items)
                    work {
                        for (item in input) {
                            try {
                                awaitCancellation()
                            } finally {
                                withContext(NonCancellable) {
                                    delay(10)
                                    releasedByConsumer.add(item)
                                }
                            }
                        }
                    }
                }
            }.start(this)

            testScheduler.runCurrent()
            assertEquals(1, execution.snapshot().channel("items").pendingSends)
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            assertEquals(listOf(1), releasedByConsumer)
            assertEquals(listOf(2, 3), released.sorted())
            assertEquals(0L, execution.snapshot().channel("items").outstanding)
            assertEquals(0L, execution.snapshot().channel("items").estimatedDepth)
        }

    @Test
    fun `abandoning an iterator releases the reserved item and the remaining buffer`() =
        runTest {
            val released = mutableListOf<Int>()
            val pipeline = dag("export") {
                val items = channel<Int>("items") { released.add(it) }
                stage("produce") { Generate(1..3, to(items)) }
                stage("peek") {
                    val input = from(items)
                    work {
                        val iterator = input.iterator()
                        assertTrue(iterator.hasNext())
                        assertTrue(iterator.hasNext())
                    }
                }
            }
            val failure = assertFailsWith<DagExecutionException> { pipeline.run() }
            assertTrue(failure.cause is AbandonedChannelException)
            assertEquals(listOf(1, 2, 3), released.sorted())
        }

    @Test
    fun `a send rejected before reaching the native channel releases its item once`() =
        runTest {
            val released = mutableListOf<Int>()
            val pipeline = dag("export") {
                val items = channel<Int>("items") {
                    released.add(it)
                    error("release failed")
                }
                stage("produce") {
                    val output = to(items)
                    work {
                        delay(10)
                        output.send(42)
                    }
                }
                stage("retire") {
                    from(items)
                    work {}
                }
            }
            supervisorScope {
                val execution = pipeline.start(this)
                val failure = assertFailsWith<DagExecutionException> { execution.await() }
                assertTrue(failure.cause is AbandonedChannelException)
                val snapshot = failure.snapshot
                assertEquals(AbandonedChannelException::class.java.name, snapshot.firstFailure?.exceptionType)
                assertEquals(1L, snapshot.cleanupFailures.count)
                assertEquals("release failed", snapshot.cleanupFailures.first?.message)
            }
            assertEquals(listOf(42), released)
        }
}
