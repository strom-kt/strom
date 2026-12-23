package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

class LifecycleTest {
    @Test
    fun `worker and initialization failures cancel siblings before cleanup and keep the first cause`() = runTest {
        for (duringSetup in listOf(false, true)) {
            val ready = CompletableDeferred<Unit>()
            val stopped = CompletableDeferred<Unit>()
            suspend fun CleanupScope.fail(): Nothing {
                ready.await()
                onCleanup { withTimeout(100) { stopped.await() } }
                error("primary")
            }
            val failure = assertFailsWith<DagExecutionException> {
                dag("export") {
                    stage("sibling") {
                        work {
                            ready.complete(Unit)
                            try {
                                awaitCancellation()
                            } finally {
                                stopped.complete(Unit)
                                error("secondary")
                            }
                        }
                    }
                    dag("nested") {
                        stage("fetch") {
                            Stage {
                                if (duringSetup) fail()
                                work { fail() }
                            }
                        }
                    }
                }.run()
            }
            assertEquals(0L, failure.snapshot.cleanupFailures.count)
            assertEquals("primary", failure.snapshot.firstFailure?.message)
            assertEquals("primary", failure.cause?.message)
            assertEquals(Status.FAILED, failure.snapshot.root.status)
        }
    }

    @Test
    fun `cancellation during cleanup skips normal queue validation and discards once`() = runTest {
        for (duringWorker in listOf(false, true)) {
            val sent = CompletableDeferred<Unit>()
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val discarded = mutableListOf<Int>()
            val cleanup: suspend () -> Unit = {
                entered.complete(Unit)
                release.await()
            }
            val execution = dag("export") {
                val items = channel<Int>("items", 1) { discarded.add(it) }
                stage("source") {
                    val output = to(items)
                    work {
                        output.send(42)
                        sent.complete(Unit)
                        awaitCancellation()
                    }
                }
                stage("sink") {
                    from(items)
                    Stage {
                        if (!duringWorker) onCleanup(cleanup)
                        work {
                            sent.await()
                            if (duringWorker) onCleanup(cleanup)
                        }
                    }
                }
            }.start(this)
            entered.await()
            execution.cancel()
            release.complete(Unit)
            assertFailsWith<CancellationException> { execution.await() }
            val snapshot = execution.snapshot()
            assertNull(snapshot.firstFailure)
            assertEquals(Status.CANCELLED, snapshot.root.status)
            assertEquals(Status.CANCELLED, snapshot.root.child("sink").status)
            if (duringWorker) assertEquals(Status.CANCELLED, snapshot.root.child("sink").workerSnapshots.single().status)
            assertEquals(listOf(42), discarded)
        }
    }

    @Test
    fun `each run cleans up its workers before closing shared resources in reverse order`() = runTest {
        val events = ConcurrentLinkedQueue<String>()
        val pipeline = dag("export") {
            stage("fetch", workers = 4) {
                Stage {
                    events.add("open")
                    val ids = AtomicInteger()
                    onCleanup { events.add("close") }
                    onCleanup { events.add("flush") }
                    work {
                        val id = ids.incrementAndGet()
                        onCleanup { events.add("release $id") }
                        onCleanup { events.add("reset $id") }
                    }
                }
            }
        }
        repeat(2) {
            withContext(Dispatchers.Default) { pipeline.run() }
            val log = events.toList()
            assertEquals(11, log.size)
            assertEquals("open", log.first())
            assertEquals(listOf("flush", "close"), log.takeLast(2))
            for (id in 1..4) {
                assertTrue(log.indexOf("reset $id") in 1 until log.indexOf("release $id"))
            }
            events.clear()
        }
    }

    @Test
    fun `invalid wiring never acquires resources`() = runTest {
        var acquired = false
        assertFailsWith<IllegalArgumentException> {
            dag("invalid") {
                val items = channel<Int>("items")
                stage("read") {
                    to(items)
                    Stage {
                        acquired = true
                        work {}
                    }
                }
            }.run()
        }
        assertEquals(false, acquired)
    }

    @Test
    fun `initialization timeout cleans up partial state without starting workers`() = runTest {
        var closed = false
        val failure = assertFailsWith<DagExecutionException> {
            dag("export") {
                stage("fetch", workers = 2) {
                    Stage {
                        onCleanup { delay(10); closed = true }
                        onCleanup { error("close failed") }
                        withTimeout(5) { awaitCancellation() }
                    }
                }
            }.run()
        }
        assertTrue(closed)
        assertIs<StageExecutionException>(failure.cause)
        assertEquals("export/fetch", failure.snapshot.firstFailure?.path)
        assertEquals("export/fetch", failure.snapshot.cleanupFailures.first?.path)
        assertTrue(failure.snapshot.root.child("fetch").workerSnapshots.all { it.status == Status.CANCELLED })
    }

    @Test
    fun `cleanup failures do not replace the worker failure or skip remaining callbacks`() = runTest {
        val failure = assertFailsWith<DagExecutionException> {
            dag("export") {
                stage("fetch") {
                    Stage {
                        onCleanup { error("shared") }
                        work {
                            onCleanup { throw InternalError("fatal") }
                            onCleanup { error("local") }
                            error("fetch failed")
                        }
                    }
                }
            }.run()
        }
        assertEquals("fetch failed", failure.cause?.message)
        assertEquals("fatal", failure.cause?.suppressed?.single()?.message)
        val cleanup = failure.snapshot.cleanupFailures
        assertEquals(2L, cleanup.count)
        assertEquals("local", cleanup.first?.message)
        assertEquals("export/fetch/worker-1", cleanup.fatal?.path)
        assertTrue(failure.snapshot.format().contains("export/fetch/worker-1  java.lang.InternalError: fatal"))
    }

    @Test
    fun `await waits for suspending cleanup on cancellation`() = runTest {
        val events = mutableListOf<String>()
        val run = dag("export") {
            stage("fetch", workers = 2) {
                Stage {
                    onCleanup { delay(5); events.add("stage") }
                    work {
                        onCleanup { delay(10); events.add("worker") }
                        awaitCancellation()
                    }
                }
            }
        }.start(this)
        testScheduler.runCurrent()
        run.cancel()
        assertFailsWith<CancellationException> { run.await() }
        assertEquals(listOf("worker", "worker", "stage"), events)
        assertNull(run.snapshot().firstFailure)
    }

    @Test
    fun `batch releases every buffered item even if one discard throws`() = runTest {
        val released = mutableListOf<Int>()
        val run = dag("export") {
            val items = channel<Int>("items")
            val batches = channel<List<Int>>("batches")
            stage("read") {
                val output = to(items)
                work {
                    for (i in 1..5) output.send(i)
                    awaitCancellation()
                }
            }
            stage("batch", workers = 2) {
                Batch(from(items), to(batches), size = 6) {
                    delay(1)
                    released.add(it)
                    if (it == 1) error("release")
                }
            }
            stage("save") { from(batches); work { awaitCancellation() } }
        }.start(this)
        testScheduler.runCurrent()
        assertEquals(5L, run.snapshot().channel("items").received)
        run.cancel()
        assertFailsWith<CancellationException> { run.await() }
        assertEquals((1..5).toList(), released.sorted())
        assertEquals(1L, run.snapshot().cleanupFailures.count)
    }

    @Test
    fun `a blocked final flush belongs only to the output channel`() = runTest {
        val discarded = mutableListOf<Int>()
        val undelivered = mutableListOf<List<Int>>()
        val run = dag("export") {
            val items = channel<Int>("items")
            val batches = channel<List<Int>>("batches", 1) { undelivered.add(it) }
            stage("read") { Generate(1..3, to(items)) }
            stage("batch") { Batch(from(items), to(batches), 2) { discarded.add(it) } }
            stage("save") { from(batches); work { awaitCancellation() } }
        }.start(this)
        testScheduler.runCurrent()
        assertEquals(1, run.snapshot().channel("batches").pendingSends)
        run.cancel()
        assertFailsWith<CancellationException> { run.await() }
        assertTrue(discarded.isEmpty())
        assertEquals(listOf(listOf(1, 2), listOf(3)), undelivered.sortedBy { it.first() })
    }
}
