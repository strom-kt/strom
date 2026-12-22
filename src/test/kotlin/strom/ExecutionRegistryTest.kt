package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class ExecutionRegistryTest {
    @Test
    fun `parallel executions are visible independently and not retained by default`() = runTest {
        val registry = ExecutionRegistry()
        val pipeline = dag("export") { stage("fetch") { Stage { awaitCancellation() } } }
        val a = pipeline.start(this, registry)
        val b = pipeline.start(this, registry)
        testScheduler.runCurrent()
        assertEquals(setOf(a.id, b.id), registry.runningSnapshots().map { it.id }.toSet())
        assertEquals(Status.RUNNING, registry.snapshot(a.id)?.root?.status)
        a.cancel()
        assertFailsWith<CancellationException> { a.await() }
        assertNull(registry.snapshot(a.id))
        assertEquals(b.id, registry.runningSnapshots().single().id)
        b.cancel()
        assertFailsWith<CancellationException> { b.await() }
        assertTrue(registry.finishedSnapshots().isEmpty())
    }

    @Test
    fun `history evicts oldest first and expires at the retention boundary`() = runTest {
        val clock = TestTimeSource()
        val registry = ExecutionRegistry(5.seconds, 2, clock)
        val pipeline = dag("fast") { stage("done") { Stage {} } }
        val runs = List(3) {
            clock += 1.seconds
            pipeline.start(this, registry).also { it.await() }
        }
        assertNull(registry.snapshot(runs[0].id))
        assertEquals(runs.drop(1).map { it.id }, registry.finishedSnapshots().map { it.id })
        clock += 4.seconds
        assertNull(registry.snapshot(runs[1].id))
        assertEquals(runs[2].id, registry.finishedSnapshots().single().id)
        clock += 1.seconds
        assertTrue(registry.finishedSnapshots().isEmpty())
    }

    @Test
    fun `listeners share the retained snapshot and unsubscribe independently despite an exception`() = runTest {
        val registry = ExecutionRegistry(retention = 60.seconds)
        val observed = mutableListOf<ExecutionSnapshot>()
        val listener: (ExecutionSnapshot) -> Unit = { observed.add(it) }
        val first = registry.onCompletion(listener)
        val broken = registry.onCompletion { error("listener failed") }
        registry.onCompletion(listener)
        val pipeline = dag("fast") { stage("done") { Stage {} } }
        pipeline.run(registry)
        assertEquals(2, observed.size)
        assertSame(observed.first(), observed.last())
        assertSame(observed.first(), registry.snapshot(observed.first().id))
        first.close()
        first.close()
        broken.close()
        pipeline.run(registry)
        assertEquals(3, observed.size)
        assertSame(registry.finishedSnapshots().last(), observed.last())
    }

    @Test
    fun `failed execution reports the worker and completed queue cleanup before notification`() = runTest {
        val registry = ExecutionRegistry()
        val snapshots = mutableListOf<ExecutionSnapshot>()
        registry.onCompletion {
            assertTrue(registry.runningSnapshots().isEmpty())
            snapshots.add(it)
        }
        supervisorScope {
            val run = dag("outer") {
                val q = channel<Int>("q", onUndelivered = { error("cleanup") })
                dag("inner") {
                    stage("source") {
                        val output = to(q)
                        Stage { output.send(1); error("failed") }
                    }
                }
                stage("sink") { from(q); Stage { awaitCancellation() } }
            }.start(this, registry)
            assertFailsWith<IllegalStateException> { run.await() }
        }
        val final = snapshots.single()
        val worker = final.root.child("inner").child("source").workerSnapshots.single()
        assertEquals("outer/inner/source/worker-1", worker.path)
        assertEquals(worker.path, final.firstFailure?.path)
        assertEquals(Status.FAILED, worker.status)
        assertEquals(1L, final.cleanupFailures.count)
        assertEquals(0L, final.channel("q").outstanding)
    }

    @Test
    fun `already cancelled scope still reports one terminal snapshot`() = runTest {
        val registry = ExecutionRegistry()
        val snapshots = mutableListOf<ExecutionSnapshot>()
        registry.onCompletion { snapshots.add(it) }
        val scope = CoroutineScope(Job().apply { cancel() })
        val run = dag("test") { stage("never") { Stage { error("unexpected") } } }.start(scope, registry)
        assertFailsWith<CancellationException> { run.await() }
        assertTrue(registry.runningSnapshots().isEmpty())
        assertEquals(Status.CANCELLED, snapshots.single().root.child("never").workerSnapshots.single().status)
    }

    @Test
    fun `concurrent short executions deliver once even without polling`() = runTest {
        val registry = ExecutionRegistry()
        val snapshots = ConcurrentLinkedQueue<ExecutionSnapshot>()
        registry.onCompletion { snapshots.add(it) }
        val gate = CompletableDeferred<Unit>()
        val pipeline = dag("fast") { stage("wait") { Stage { gate.await() } } }
        withContext(Dispatchers.Default) {
            val runs = List(100) { pipeline.start(this, registry) }
            gate.complete(Unit)
            runs.forEach { it.await() }
            assertEquals(runs.size, snapshots.size)
            assertEquals(runs.map { it.id }.toSet(), snapshots.map { it.id }.toSet())
        }
    }
}
