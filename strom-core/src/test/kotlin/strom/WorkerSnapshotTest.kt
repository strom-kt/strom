package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class WorkerSnapshotTest {
    @Test
    fun `sequential merge exposes both ends of a deadlock until cancellation`() = runTest {
        val execution = dag("cache") {
            val hits = channel<Int>("hits", 1)
            val misses = channel<Int>("misses", 1)
            stage("lookup") {
                val hit = to(hits)
                val miss = to(misses)
                Stage { miss.send(1); miss.send(2); hit.send(3) }
            }
            stage("merge") {
                val first = from(hits)
                val second = from(misses)
                Stage {
                    for (item in first) Unit
                    for (item in second) Unit
                }
            }
        }.start(this)
        testScheduler.runCurrent()
        val live = execution.snapshot()
        val producer = live.root.child("lookup").workerSnapshots.single()
        assertEquals(1L, producer.emitted)
        assertEquals(1L, live.channel("misses").estimatedDepth)
        val send = producer.pendingOperations.single()
        assertEquals(Operation.SEND, send.operation)
        assertEquals("cache/misses", send.channelPath)
        assertTrue(send.since in assertNotNull(producer.startedAt)..live.capturedAt)
        val read = live.root.child("merge").workerSnapshots.single().pendingOperations.single()
        assertEquals(Operation.RECEIVE, read.operation)
        assertEquals("cache/hits", read.channelPath)
        execution.cancel()
        assertFailsWith<CancellationException> { execution.await() }
        for (stage in execution.snapshot().root.children) {
            val worker = stage.workerSnapshots.single()
            assertEquals(Status.CANCELLED, worker.status)
            assertNotNull(worker.finishedAt)
            assertTrue(worker.pendingOperations.isEmpty())
        }
        assertEquals(send, producer.pendingOperations.single())
    }

    @Test
    fun `child coroutines report simultaneous reads under their shared worker`() = runTest {
        val ready = CompletableDeferred<Unit>()
        val execution = dag("cache") {
            val channels = listOf(channel<Int>("hits"), channel<Int>("misses"))
            stage("lookup") {
                val outputs = channels.map { to(it) }
                Stage { ready.await(); outputs.forEach { it.send(1) } }
            }
            stage("merge") {
                val inputs = channels.map { from(it) }
                Stage {
                    coroutineScope { inputs.map { async { for (item in it) Unit } }.awaitAll() }
                }
            }
        }.start(this)
        testScheduler.runCurrent()
        val reads = execution.snapshot().root.child("merge").workerSnapshots.single().pendingOperations
        assertEquals(setOf("cache/hits", "cache/misses"), reads.map { it.channelPath }.toSet())
        ready.complete(Unit)
        execution.await()
        val worker = execution.snapshot().root.child("merge").workerSnapshots.single()
        assertEquals(Status.COMPLETED, worker.status)
        assertEquals(2L, worker.received)
        assertNotNull(worker.lastProgressAt)
        assertTrue(worker.pendingOperations.isEmpty())
    }

    @Test
    fun `a busy peer cannot hide a worker stalled outside Strom`() = runTest {
        val execution = dag("export") {
            val items = channel<Int>("items")
            stage("produce") { Generate(1..5, to(items)) }
            stage("fetch", workers = 2) {
                val input = from(items)
                Stage { for (item in input) if (item == 1) awaitCancellation() }
            }
        }.start(this)
        testScheduler.runCurrent()
        val stage = execution.snapshot().root.child("fetch")
        val stalled = stage.workerSnapshots.single { it.status == Status.RUNNING }
        assertEquals(1L, stalled.received)
        assertTrue(stalled.pendingOperations.isEmpty())
        val peer = stage.workerSnapshots.single { it.status == Status.COMPLETED }
        assertEquals(4L, peer.received)
        assertEquals(5L, stage.received)
        assertEquals(1, stage.activeWorkers)
        execution.cancel()
        assertFailsWith<CancellationException> { execution.await() }
    }
}
