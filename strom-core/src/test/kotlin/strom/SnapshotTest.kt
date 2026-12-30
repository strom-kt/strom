package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.test.runTest
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SnapshotTest {
    private fun ExecutionSnapshot.at(time: Instant) =
        ExecutionSnapshot(
            id,
            topology,
            root,
            channels,
            firstFailure,
            time,
            cleanupFailures,
            cleanup,
            isFinal,
        )

    @Test
    fun `progress follows completed transfers through nested DAGs and draining queues`() =
        runTest {
            val start = CompletableDeferred<Unit>()
            val drain = CompletableDeferred<Unit>()
            val execution = dag("export") {
                val items = channel<Int>("items", 1)
                stage("source") {
                    val output = to(items)
                    work {
                        start.await()
                        output.send(1)
                        output.send(2)
                    }
                }
                dag("nested") {
                    stage("sink") {
                        val input = from(items)
                        work { for (item in input) drain.await() }
                    }
                }
            }.start(this)

            testScheduler.runCurrent()
            val waiting = execution.snapshot()
            assertEquals(1, waiting.channel("items").pendingReceives)
            assertNull(waiting.channel("items").lastReceivedAt)
            assertNull(waiting.root.lastProgressAt)
            val read = waiting.root
                .child("nested")
                .child("sink")
                .workerSnapshots
                .single()
                .pendingOperations
                .single()
            val summary = waiting.at(read.since.plusSeconds(12)).format()
            assertTrue("nested  RUNNING\n    sink  RUNNING  workers=1/1" in summary)
            assertTrue("RECEIVE export/items for 12s" in summary)
            assertTrue("pendingReceives=1" in summary)
            start.complete(Unit)
            testScheduler.runCurrent()
            val middle = execution.snapshot()
            val queue = middle.channel("items")
            assertEquals(ChannelStatus.DRAINING, queue.status)
            assertEquals(1L, queue.outstanding)
            val sent = assertNotNull(queue.lastSentAt)
            val received = assertNotNull(queue.lastReceivedAt)
            assertEquals(sent, middle.root.child("source").lastProgressAt)
            assertEquals(received, middle.root.child("nested").lastProgressAt)
            assertEquals(maxOf(sent, received), middle.root.lastProgressAt)
            assertTrue(sent in waiting.capturedAt..middle.capturedAt)

            drain.complete(Unit)
            execution.await()
            val done = execution.snapshot()
            val final = done.channel("items")
            val text = done.format()
            assertEquals(text, done.at(done.capturedAt.plusSeconds(60)).format())
            assertTrue("items  CLOSED  capacity=1  sent=2  received=2" in text)
            assertTrue("worker-1" !in text && "First failure" !in text)
            assertEquals(ChannelStatus.CLOSED, final.status)
            assertEquals(sent, final.lastSentAt)
            assertTrue(assertNotNull(final.lastReceivedAt) in middle.capturedAt..done.capturedAt)
            assertEquals(final.lastReceivedAt, done.root.lastProgressAt)
            assertEquals(1L, final.received - queue.received)
        }

    @Test
    fun `cancelling blocked sends and discarding buffered items does not count as progress`() =
        runTest {
            val execution = dag("export") {
                val blocked = channel<Int>("blocked", 0)
                val buffered = channel<Int>("buffered", 1)
                stage("send") { Generate(1..1, to(blocked)) }
                stage("fill") { Generate(1..1, to(buffered)) }
                stage("wait") {
                    from(blocked)
                    from(buffered)
                    work { awaitCancellation() }
                }
            }.start(this)
            testScheduler.runCurrent()
            val live = execution.snapshot()
            assertEquals(1, live.channel("blocked").pendingSends)
            assertNull(live.channel("blocked").lastSentAt)
            assertNull(live.root.child("send").lastProgressAt)
            assertEquals(ChannelStatus.DRAINING, live.channel("buffered").status)
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            val cancelled = execution.snapshot()
            assertTrue(cancelled.channels.all { it.status == ChannelStatus.CANCELLED && it.lastReceivedAt == null })
            assertEquals(live.root.lastProgressAt, cancelled.root.lastProgressAt)
        }
}
