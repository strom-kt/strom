package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class ExecutionTest {
    @Test
    fun `a worker timeout fails the stage and preserves the timeout cause`() = runTest {
        val pipeline = dag("export") {
            subgraph("resolve") {
                stage("fetch") { Stage { withTimeout(10) { awaitCancellation() } } }
            }
        }
        supervisorScope {
            val execution = pipeline.start(this)
            val failure = assertFailsWith<StageExecutionException> { execution.await() }
            assertTrue(failure.cause is TimeoutCancellationException)
            assertEquals("export/resolve/fetch", failure.stagePath)
            val root = execution.snapshot().root
            assertEquals(Status.FAILED, root.status)
            assertEquals(Status.FAILED, root.child("resolve").child("fetch").status)
        }
    }

    @Test
    fun `returning early fails a blocked sender`() = runTest {
        checkAbandonedQueue(capacity = 0)
    }

    @Test
    fun `returning early fails even after the producer closed a buffered queue`() = runTest {
        checkAbandonedQueue(capacity = 10)
    }

    private suspend fun checkAbandonedQueue(capacity: Int) {
        val pipeline = dag("export") {
            val queue = channel<Int>("items", capacity)
            stage("produce") { Generate(1..10, out(queue)) }
            stage("takeOne") {
                val input = from(queue)
                Stage {
                    delay(10)
                    for (item in input) break
                }
            }
        }
        val failure = assertFailsWith<IllegalStateException> { withTimeout(1000) { pipeline.run() } }
        assertTrue(failure.message.orEmpty().contains("export/items"))
    }

    @Test
    fun `a consumer can finish while its producer cleans up but cannot miss a later send`() = runTest {
        fun pipeline(sendAgain: Boolean) = dag("export") {
            val queue = channel<Int>("items", 1)
            stage("produce") {
                val output = out(queue)
                Stage {
                    output.send(1)
                    delay(10)
                    if (sendAgain) output.send(2)
                }
            }
            stage("takeOne") {
                val input = from(queue)
                Stage { for (item in input) break }
            }
        }
        pipeline(false).run()
        assertFailsWith<IllegalStateException> { pipeline(true).run() }
    }

    @Test
    fun `concurrent runs have independent queues and expose backpressure`() = runTest {
        val release = CompletableDeferred<Unit>()
        val values = mutableListOf<Int>()
        val pipeline = dag("export") {
            val queue = channel<Int>("queue", 1)
            stage("read") { Generate(1..3, out(queue)) }
            stage("write") {
                val input = from(queue)
                Stage {
                    release.await()
                    for (value in input) values.add(value)
                }
            }
        }
        val first = pipeline.start(this)
        val second = pipeline.start(this)
        testScheduler.runCurrent()
        assertNotEquals(first.id, second.id)
        val live = second.snapshot()
        assertNotNull(live.root.startedAt)
        assertEquals(1, live.root.child("read").activeWorkers)
        assertEquals(1L, live.channel("queue").estimatedDepth)
        assertEquals(1, live.channel("queue").pendingSends)
        first.cancel()
        assertFailsWith<CancellationException> { first.await() }
        assertEquals(Status.CANCELLED, first.snapshot().root.status)
        assertTrue(first.snapshot().channel("queue").closed)
        assertFalse(second.snapshot().channel("queue").closed)
        release.complete(Unit)
        second.await()
        assertEquals(listOf(1, 2, 3), values)
        val done = second.snapshot()
        assertEquals(Status.COMPLETED, done.root.status)
        assertNotNull(done.root.finishedAt)
        assertEquals(3L, done.root.child("write").received)
        assertEquals(0, done.channel("queue").pendingSends)
    }

    @Test
    fun `nested failure cancels blocked upstream but a supervised sibling survives`() = runTest {
        val release = CompletableDeferred<Unit>()
        val bad = dag("broken") {
            val queue = channel<Int>("queue", 0)
            stage("read") { Generate(1..10, out(queue)) }
            subgraph("process") {
                stage("fail") {
                    val input = from(queue)
                    Stage { for (value in input) error("bad $value") }
                }
            }
        }
        val good = dag("healthy") { stage("wait") { Stage { release.await() } } }
        supervisorScope {
            val sibling = good.start(this)
            val failed = bad.start(this)
            assertEquals("bad 1", assertFailsWith<IllegalStateException> { failed.await() }.message)
            val snapshot = failed.snapshot()
            assertEquals(Status.FAILED, snapshot.root.status)
            assertEquals(Status.FAILED, snapshot.root.child("process").child("fail").status)
            assertEquals(Status.CANCELLED, snapshot.root.child("read").status)
            assertTrue(snapshot.channel("queue").closed)
            release.complete(Unit)
            sibling.await()
        }
    }

    @Test
    fun `parent cancellation reaches nested workers`() = runTest {
        lateinit var execution: DagExecution
        val parent = launch {
            execution = dag("outer") {
                subgraph("inner") { stage("wait", workers = 3) { Stage { awaitCancellation() } } }
            }.start(this)
        }
        testScheduler.runCurrent()
        assertEquals(3, execution.snapshot().root.child("inner").child("wait").activeWorkers)
        parent.cancel()
        parent.join()
        val worker = execution.snapshot().root.child("inner").child("wait")
        assertEquals(0, worker.activeWorkers)
        assertEquals(Status.CANCELLED, worker.status)
    }

    @Test
    fun `merge drains both inputs concurrently even if the second produces first`() = runTest {
        val values = mutableListOf<Int>()
        dag("merge") {
            val left = channel<Int>("left", 0)
            val right = channel<Int>("right", 0)
            val merged = channel<Int>("merged", 1)
            stage("split") {
                val a = out(left)
                val b = out(right)
                Stage {
                    b.send(2)
                    a.send(1)
                }
            }
            stage("merge") {
                val inputs = listOf(from(left), from(right))
                val output = out(merged)
                Stage {
                    coroutineScope {
                        for (input in inputs) launch { for (item in input) output.send(item) }
                    }
                }
            }
            stage("store") { Collect(from(merged), values) }
        }.run()
        assertEquals(listOf(1, 2), values.sorted())
    }

    @Test
    fun `parallel producers close the queue only after every worker finishes`() = runTest {
        val values = mutableListOf<Int>()
        val pipeline = dag("parallel") {
            val input = channel<Int>("input", 2)
            val output = channel<Int>("output", 2)
            stage("first") { Generate(1..1000, out(input)) }
            stage("second") { Generate(1001..2000, out(input)) }
            stage("forward", workers = 8) {
                val source = from(input)
                val target = out(output)
                Stage { for (item in source) target.send(item) }
            }
            stage("store") { Collect(from(output), values) }
        }
        withContext(Dispatchers.Default) {
            val execution = pipeline.start(this)
            execution.await()
            assertEquals(2000L, execution.snapshot().root.child("forward").emitted)
        }
        assertEquals((1..2000).toList(), values.sorted())
    }

    @Test
    fun `invalid wiring fails before workers start`() = runTest {
        val cycle = dag("cycle") {
            val a = channel<Int>("a")
            val b = channel<Int>("b")
            stage("one") { from(a); out(b); Stage { error("started") } }
            stage("two") { from(b); out(a); Stage { error("started") } }
        }
        assertFailsWith<IllegalArgumentException> { cycle.start(this) }
        val dangling = dag("dangling") {
            val queue = channel<Int>("queue")
            stage("read") { Generate(1..10, out(queue)) }
        }
        assertFailsWith<IllegalArgumentException> { dangling.start(this) }
    }
}
