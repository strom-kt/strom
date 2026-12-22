package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeoutOrNull
import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OwnershipTest {
    @Test
    fun `a fatal release on a suspended send reaches await after other items are released`() = runTest {
        supervisorScope {
            val released = mutableListOf<Int>()
            val execution = dag("export") {
                val items = channel<Int>("items", 1) {
                    released.add(it)
                    if (it == 2) throw InternalError("suspended release")
                }
                stage("produce") { Generate(1..2, to(items)) }
                stage("wait") { from(items); Stage { awaitCancellation() } }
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
            assertEquals("export/items", fatal.channelPath)
            assertEquals(InternalError::class.java.name, fatal.exceptionType)
            assertEquals(failure.message, fatal.message)
        }
    }

    @Test
    fun `subscribers see the first fatal cleanup error alongside later ordinary failures`() = runTest {
        val registry = ExecutionRegistry()
        val alerts = registry.subscribe("alerts")
        val pipeline = dag("export") {
            val items = channel<Int>("items", capacity = 0) {
                if (it == 2) throw IOException("ordinary")
                throw InternalError("fatal $it")
            }
            stage("produce") {
                val output = to(items)
                Stage { for (item in 1..3) withTimeoutOrNull(10) { output.send(item) } }
            }
            stage("wait") {
                val input = from(items)
                Stage { delay(100); for (item in input) error("unexpected $item") }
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
        assertTrue("export/items  java.io.IOException: ordinary" in summary)
        assertTrue("export/items  java.lang.InternalError: fatal 1" in summary)
    }

    @Test
    fun `JVM errors escape cleanup for buffered and reserved items`() = runTest {
        for (reserve in listOf(false, true)) supervisorScope {
            val execution = dag("export") {
                val items = channel<Int>("items") { throw InternalError("fatal release") }
                stage("produce") { Generate(1..1, to(items)) }
                stage("wait") {
                    val input = from(items)
                    Stage {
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

    @Test
    fun `throwing callbacks cannot strand reserved items or other queues`() = runTest {
        val attempts = mutableListOf<Int>()
        val execution = dag("export") {
            val a = channel<Int>("a") {
                attempts.add(it)
                throw IOException("release failed")
            }
            val b = channel<Int>("b", onUndelivered = attempts::add)
            stage("first") { Generate(1..4, to(a)) }
            stage("second") { Generate(5..8, to(b)) }
            stage("wait") {
                val input = from(a)
                from(b)
                Stage {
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
        val first = assertNotNull(snapshot.cleanupFailures.first)
        assertEquals("export/a", first.channelPath)
        assertEquals(IOException::class.java.name, first.exceptionType)
        assertEquals("release failed", first.message)
    }

    @Test
    fun `a handled send timeout can report cleanup failure without failing the run`() = runTest {
        val execution = dag("export") {
            dag("nested") {
                val items = channel<Int>("items", capacity = 0) { error("release $it") }
                stage("produce") {
                    val output = to(items)
                    Stage { withTimeoutOrNull(10) { output.send(1) } }
                }
                stage("consume") {
                    val input = from(items)
                    Stage { delay(20); for (item in input) error("unexpected $item") }
                }
            }
        }.start(this)
        execution.await()
        val snapshot = execution.snapshot()
        assertEquals(Status.COMPLETED, snapshot.root.status)
        assertNull(snapshot.firstFailure)
        assertEquals(1L, snapshot.cleanupFailures.count)
        assertEquals("export/nested/items", snapshot.cleanupFailures.first?.channelPath)
    }

    @Test
    fun `cancellation releases buffered and suspended sends but not received or unsent items`() = runTest {
        val released = mutableListOf<Int>()
        val taken = mutableListOf<Int>()
        val execution = dag("export") {
            val items = channel<Int>("items", capacity = 1, onUndelivered = released::add)
            stage("produce") { Generate(1..4, to(items)) }
            stage("consume") {
                val input = from(items)
                Stage {
                    for (item in input) {
                        taken.add(item)
                        awaitCancellation()
                    }
                }
            }
        }.start(this)

        testScheduler.runCurrent()
        assertEquals(1, execution.snapshot().channel("items").pendingSends)
        execution.cancel()
        assertFailsWith<CancellationException> { execution.await() }
        assertEquals(listOf(1), taken)
        assertEquals(listOf(2, 3), released.sorted())
        assertEquals(0L, execution.snapshot().channel("items").outstanding)
    }

    @Test
    fun `abandoning an iterator releases the reserved item and the remaining buffer`() = runTest {
        val released = mutableListOf<Int>()
        val pipeline = dag("export") {
            val items = channel<Int>("items", onUndelivered = released::add)
            stage("produce") { Generate(1..3, to(items)) }
            stage("peek") {
                val input = from(items)
                Stage {
                    val iterator = input.iterator()
                    assertTrue(iterator.hasNext())
                    assertTrue(iterator.hasNext())
                }
            }
        }
        val failure = assertFailsWith<DagExecutionException> { pipeline.run() }
        assertTrue(failure.cause is AbandonedQueueException)
        assertEquals(listOf(1, 2, 3), released.sorted())
    }

    @Test
    fun `a send rejected before reaching the native channel releases its item once`() = runTest {
        val released = mutableListOf<Int>()
        val pipeline = dag("export") {
            val items = channel<Int>("items") {
                released.add(it)
                error("release failed")
            }
            stage("produce") {
                val output = to(items)
                Stage {
                    delay(10)
                    output.send(42)
                }
            }
            stage("retire") {
                from(items)
                Stage {}
            }
        }
        supervisorScope {
            val execution = pipeline.start(this)
            val failure = assertFailsWith<DagExecutionException> { execution.await() }
            assertTrue(failure.cause is AbandonedQueueException)
            val snapshot = failure.snapshot
            assertEquals(AbandonedQueueException::class.java.name, snapshot.firstFailure?.exceptionType)
            assertEquals(1L, snapshot.cleanupFailures.count)
            assertEquals("release failed", snapshot.cleanupFailures.first?.message)
        }
        assertEquals(listOf(42), released)
    }
}
