package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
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
import kotlin.time.Duration.Companion.seconds

class LifecycleTest {
    @Test
    fun `cleanup history keeps the first ten summaries including timeouts across scopes`() =
        runTest {
            val snapshot = dag("export") {
                resource {
                    repeat(10) { index -> onCleanup { error("root $index") } }
                }
                stage("fetch") {
                    Stage {
                        onCleanup { error("shared") }
                        work {
                            onCleanup { error("x".repeat(2048)) }
                            onCleanup { withTimeout(10) { awaitCancellation() } }
                        }
                    }
                }
            }.run()
            val cleanup = snapshot.cleanupFailures
            assertEquals(13L, cleanup.count)
            assertEquals(3L, cleanup.omitted)
            assertEquals(TimeoutCancellationException::class.java.name, cleanup.first?.exceptionType)
            assertEquals("dag:export/stage:fetch/worker:1", cleanup.first?.path?.format(includeTypes = true))
            assertEquals("x".repeat(1024), cleanup.entries[1].message)
            assertEquals("dag:export/stage:fetch", cleanup.entries[2].path.format(includeTypes = true))
            assertEquals(List(7) { "dag:export" }, cleanup.entries.drop(3).map { it.path.format(includeTypes = true) })
            assertEquals((9 downTo 3).map { "root $it" }, cleanup.entries.drop(3).map { it.message })
            val formatted = snapshot.format()
            assertTrue("root 3" in formatted && "root 2" !in formatted && "3 more omitted" in formatted)
        }

    @Test
    fun `concurrent releases count every exception after the history fills`() =
        runTest {
            val snapshot = withContext(Dispatchers.Default) {
                dag("export") {
                    stage("fetch", workers = 64) {
                        work { onCleanup { error("release") } }
                    }
                }.run()
            }
            assertEquals(64L, snapshot.cleanupFailures.count)
            assertEquals(
                10,
                snapshot.cleanupFailures.entries
                    .map { it.path }
                    .distinct()
                    .size,
            )
        }

    @Test
    fun `local timeouts stop siblings before attached children finish cleanup`() =
        runTest {
            for (duringSetup in listOf(false, true)) {
                val events = mutableListOf<String>()

                suspend fun timeOut(): Nothing {
                    CoroutineScope(currentCoroutineContext()).launch {
                        try {
                            awaitCancellation()
                        } finally {
                            withContext(NonCancellable) { delay(100) }
                            events.add("child closed")
                        }
                    }
                    withTimeout(10) { awaitCancellation() }
                }
                val failure = assertFailsWith<DagExecutionException> {
                    dag("export") {
                        stage("save") {
                            work {
                                try {
                                    delay(50)
                                    events.add("committed")
                                } finally {
                                    events.add("save stopped")
                                }
                            }
                        }
                        stage("fetch") {
                            Stage {
                                if (duringSetup) timeOut()
                                work { timeOut() }
                            }
                        }
                    }.run()
                }
                assertEquals(listOf("save stopped", "child closed"), events)
                assertEquals(
                    Status.CANCELLED,
                    failure.snapshot.root
                        .child("save")
                        .status,
                )
                assertEquals(
                    if (duringSetup) "export/fetch" else "export/fetch/worker-1",
                    failure.snapshot.firstFailure
                        ?.path
                        ?.format(),
                )
                val primary = assertIs<NodeExecutionException>(failure.cause)
                assertEquals(
                    failure.snapshot.root
                        .child("fetch")
                        .path,
                    primary.path,
                )
                assertIs<TimeoutCancellationException>(primary.cause)
                assertTrue(failure.cause!!.suppressed.isEmpty())
            }
        }

    @Test
    fun `local timeouts preserve attached child rollback failures during setup and work`() =
        runTest {
            for (duringSetup in listOf(false, true)) {
                for (rollback in listOf(IllegalStateException("rollback failed"), InternalError("rollback failed"))) {
                    suspend fun timeOut(): Nothing {
                        val ready = CompletableDeferred<Unit>()
                        CoroutineScope(currentCoroutineContext()).launch {
                            try {
                                ready.complete(Unit)
                                awaitCancellation()
                            } finally {
                                throw rollback
                            }
                        }
                        ready.await()
                        withTimeout(10) { awaitCancellation() }
                    }
                    val failure = assertFailsWith<DagExecutionException> {
                        dag("export") {
                            stage("fetch") {
                                Stage {
                                    if (duringSetup) timeOut()
                                    work { timeOut() }
                                }
                            }
                        }.run()
                    }
                    val primary = assertIs<NodeExecutionException>(failure.cause)
                    assertEquals(
                        failure.snapshot.root
                            .child("fetch")
                            .path,
                        primary.path,
                    )
                    assertIs<TimeoutCancellationException>(primary.cause)
                    assertEquals(TimeoutCancellationException::class.java.name, failure.snapshot.firstFailure?.exceptionType)
                    val cleanup = failure.snapshot.cleanupFailures
                    assertEquals(0L, cleanup.count)
                    assertTrue(cleanup.entries.isEmpty())
                    assertNull(cleanup.fatal)
                    val secondary = primary.suppressed.single()
                    assertEquals(rollback.javaClass, secondary.javaClass)
                    assertEquals(rollback.message, secondary.message)
                }
            }
        }

    @Test
    fun `timeout of the parent remains ordinary cancellation`() =
        runTest {
            lateinit var execution: DagExecution
            assertFailsWith<TimeoutCancellationException> {
                withTimeout(10) {
                    execution = dag("export") {
                        stage("fetch") { work { awaitCancellation() } }
                    }.start(this)
                    execution.await()
                }
            }
            val snapshot = execution.snapshot()
            assertNull(snapshot.firstFailure)
            assertEquals(Status.CANCELLED, snapshot.root.status)
            assertEquals(
                Status.CANCELLED,
                snapshot.root
                    .child("fetch")
                    .workerSnapshots
                    .single()
                    .status,
            )
        }

    @Test
    fun `fatal cleanup initiating cancellation stays primary when a sibling fails on exit`() =
        runTest {
            val ready = CompletableDeferred<Unit>()
            val fatal = assertFailsWith<InternalError> {
                dag("export") {
                    stage("wait") {
                        work {
                            ready.complete(Unit)
                            try {
                                awaitCancellation()
                            } finally {
                                error("secondary")
                            }
                        }
                    }
                    stage("fetch") {
                        work {
                            ready.await()
                            onCleanup { throw InternalError("fatal") }
                        }
                    }
                }.run()
            }
            assertEquals("fatal", fatal.message)
            // Coroutine debug mode can wrap the original error when run() resumes.
            val suppressed = generateSequence<Throwable>(fatal) { it.cause }.flatMap { it.suppressed.asSequence() }
            assertEquals("secondary", assertIs<IllegalStateException>(suppressed.single()).message)
        }

    @Test
    fun `initialization child failure cancels a sibling before waiting for worker cleanup`() =
        runTest {
            val ready = CompletableDeferred<Unit>()
            val workerStarted = CompletableDeferred<Unit>()
            val stopped = CompletableDeferred<Unit>()
            val events = mutableListOf<String>()
            val failure = assertFailsWith<DagExecutionException> {
                dag("export") {
                    stage("sibling") {
                        work {
                            ready.complete(Unit)
                            try {
                                awaitCancellation()
                            } finally {
                                events.add("sibling stopped")
                                stopped.complete(Unit)
                            }
                        }
                    }
                    dag("nested") {
                        stage("fetch") {
                            Stage {
                                CoroutineScope(currentCoroutineContext()).launch {
                                    ready.await()
                                    workerStarted.await()
                                    error("child failed")
                                }
                                onCleanup { events.add("stage closed") }
                                work {
                                    onCleanup {
                                        withTimeout(100) { stopped.await() }
                                        events.add("worker closed")
                                    }
                                    workerStarted.complete(Unit)
                                    awaitCancellation()
                                }
                            }
                        }
                    }
                }.run()
            }
            assertEquals(listOf("sibling stopped", "worker closed", "stage closed"), events)
            assertEquals(
                "export/nested/fetch",
                failure.snapshot.firstFailure
                    ?.path
                    ?.format(),
            )
            assertEquals("child failed", failure.cause?.message)
            assertEquals(0L, failure.snapshot.cleanupFailures.count)
        }

    @Test
    fun `a fatal cleanup wrapping the original failure cannot replace it or create a cycle`() =
        runTest {
            val original = object : IllegalArgumentException("primary") {}
            val failure = assertFailsWith<DagExecutionException> {
                dag("export") {
                    resource { onCleanup { throw InternalError("close", original) } }
                    stage("fetch") { work { throw original } }
                }.run()
            }
            assertEquals(original, failure.cause)
            assertTrue(original.suppressed.isEmpty())
            assertEquals(
                "close",
                failure.snapshot.cleanupFailures.fatal
                    ?.message,
            )
        }

    @Test
    fun `captured root and nested builders cannot change wiring during cleanup`() =
        runTest {
            fun DagBuilder.tryLateWiring() {
                val builder = this
                resource {
                    onCleanup { builder.stage("late") { work {} } }
                    onCleanup { builder.channel<Int>("late") }
                    onCleanup { builder.dag("extra") {} }
                    onCleanup { builder.resource { Unit } }
                }
            }
            val snapshot = dag("export") {
                tryLateWiring()
                dag("nested") { tryLateWiring() }
            }.run()
            assertEquals(8L, snapshot.cleanupFailures.count)
            assertEquals(IllegalStateException::class.java.name, snapshot.cleanupFailures.first?.exceptionType)
            assertTrue(snapshot.channels.isEmpty())
            assertTrue(
                snapshot.root.children
                    .single()
                    .children
                    .isEmpty(),
            )
        }

    @Test
    fun `cancellation joins child coroutines then cleans up each ancestor and its queues`() =
        runTest {
            val events = mutableListOf<String>()
            val run = dag("export") {
                resource { onCleanup { events.add("root") } }
                dag("nested") {
                    resource {
                        onCleanup {
                            delay(1)
                            events.add("nested")
                        }
                        onCleanup {
                            events.add("flush")
                            error("flush failed")
                        }
                    }
                    val items = channel<Int>("items") { events.add("discard $it") }
                    stage("read") { Generate(1..1, to(items)) }
                    stage("sink") {
                        from(items)
                        Stage {
                            onCleanup { events.add("stage") }
                            work {
                                onCleanup { events.add("worker") }
                                CoroutineScope(currentCoroutineContext()).launch {
                                    try {
                                        awaitCancellation()
                                    } finally {
                                        events.add("child")
                                    }
                                }
                            }
                        }
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            assertTrue(events.isEmpty())
            run.cancel()
            assertFailsWith<CancellationException> { run.await() }
            assertEquals(listOf("child", "worker", "stage", "discard 1", "flush", "nested", "root"), events)
            assertEquals(
                "dag:export/dag:nested",
                run
                    .snapshot()
                    .cleanupFailures.first
                    ?.path
                    ?.format(includeTypes = true),
            )
            assertNull(run.snapshot().firstFailure)
        }

    @Test
    fun `each nested DAG cleans up on success without waiting for unrelated siblings`() =
        runTest {
            val events = mutableListOf<String>()
            val pipeline = dag("export") {
                val closed = resource {
                    onCleanup { events.add("root") }
                    CompletableDeferred<Unit>()
                }
                dag("nested") {
                    resource {
                        val signal = closed.value
                        onCleanup {
                            events.add("nested")
                            signal.complete(Unit)
                        }
                    }
                    stage("read") { work { events.add("read") } }
                }
                stage("other") {
                    work {
                        closed.value.await()
                        events.add("other")
                    }
                }
            }
            repeat(2) { pipeline.run() }
            val expected = listOf("read", "nested", "other", "root")
            assertEquals(expected + expected, events)
        }

    @Test
    fun `parent and sibling stages cannot read or write a nested DAG's channel`() {
        for (sibling in listOf(false, true)) {
            for (read in listOf(false, true)) {
                val failure = assertFailsWith<IllegalArgumentException> {
                    dag("export") {
                        lateinit var items: Connection<Int>
                        dag("part") {
                            items = channel("items")
                            stage("inside") {
                                if (read) to(items) else from(items)
                                work {}
                            }
                        }

                        fun DagBuilder.outside() {
                            stage("outside") {
                                if (read) from(items) else to(items)
                                work {}
                            }
                        }
                        if (sibling) dag("partner") { outside() } else outside()
                    }
                }
                val stage = if (sibling) "export/partner/outside" else "export/outside"
                assertTrue(failure.message.orEmpty().contains(stage))
                assertTrue(failure.message.orEmpty().contains("export/part/items"))
            }
        }
    }

    @Test
    fun `sibling DAGs share a channel owned by their common ancestor until cancellation`() =
        runTest {
            val events = mutableListOf<String>()
            val run = dag("export") {
                val items = channel<Int>("items") { events.add("discard $it") }
                resource { onCleanup { events.add("root") } }
                dag("nested") {
                    dag("source") {
                        stage("read") { Generate(1..1, to(items)) }
                    }
                    resource { onCleanup { events.add("nested") } }
                }
                dag("destination") {
                    stage("sink") {
                        from(items)
                        work {
                            onCleanup { events.add("sink") }
                            awaitCancellation()
                        }
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            assertEquals(listOf("nested"), events)
            run.cancel()
            assertFailsWith<CancellationException> { run.await() }
            assertEquals(listOf("nested", "sink", "discard 1", "root"), events)
        }

    @Test
    fun `fatal lifecycle cleanup cancels siblings and still runs ancestor cleanup`() =
        runTest {
            val events = mutableListOf<String>()
            val ready = CompletableDeferred<Unit>()
            val registry = ExecutionRegistry()
            val failure = assertFailsWith<InternalError> {
                dag("export") {
                    resource { onCleanup { events.add("root") } }
                    dag("nested") {
                        resource { onCleanup { events.add("nested") } }
                        stage("fail") {
                            work {
                                ready.await()
                                onCleanup { throw InternalError("close") }
                            }
                        }
                    }
                    stage("wait") {
                        work {
                            ready.complete(Unit)
                            try {
                                awaitCancellation()
                            } finally {
                                events.add("stopped")
                            }
                        }
                    }
                }.run(registry)
            }
            assertEquals("close", failure.message)
            assertEquals(setOf("nested", "stopped"), events.dropLast(1).toSet())
            assertEquals("root", events.last())
            val snapshot = registry.finishedSnapshots().single()
            val nested = snapshot.root.child("nested")
            val stage = nested.child("fail")
            assertEquals(Status.FAILED, stage.workerSnapshots.single().status)
            assertEquals(Status.FAILED, stage.status)
            assertEquals(Status.FAILED, nested.status)
            assertEquals(Status.CANCELLED, snapshot.root.child("wait").status)
            assertNull(snapshot.firstFailure)
            assertEquals(
                "dag:export/dag:nested/stage:fail/worker:1",
                snapshot.cleanupFailures.fatal
                    ?.path
                    ?.format(includeTypes = true),
            )
        }

    @Test
    fun `fatal stage cleanup fails the stage but leaves completed workers intact`() =
        runTest {
            val registry = ExecutionRegistry()
            val pipeline = dag("export") {
                stage("fetch", workers = 2) {
                    resource { onCleanup { throw InternalError("close") } }
                    work { }
                }
            }

            assertFailsWith<InternalError> { pipeline.run(registry) }
            val snapshot = registry.finishedSnapshots().single()
            val stage = snapshot.root.child("fetch")
            assertEquals(Status.FAILED, snapshot.root.status)
            assertEquals(Status.FAILED, stage.status)
            assertEquals(listOf(Status.COMPLETED, Status.COMPLETED), stage.workerSnapshots.map { it.status })
            assertNull(snapshot.firstFailure)
            assertEquals(
                "dag:export/stage:fetch",
                snapshot.cleanupFailures.fatal
                    ?.path
                    ?.format(includeTypes = true),
            )
        }

    @Test
    fun `attached children finish before worker and stage resources close`() =
        runTest {
            val events = mutableListOf<String>()
            dag("export") {
                stage("fetch") {
                    Stage {
                        onCleanup { events.add("stage closed") }
                        CoroutineScope(currentCoroutineContext()).launch {
                            delay(20)
                            events.add("stage used")
                        }
                        work {
                            onCleanup { events.add("worker closed") }
                            CoroutineScope(currentCoroutineContext()).launch {
                                delay(10)
                                events.add("worker used")
                            }
                        }
                    }
                }
            }.run()
            assertEquals(listOf("worker used", "worker closed", "stage used", "stage closed"), events)
        }

    @Test
    fun `attached child failures identify the owning stage or worker`() =
        runTest {
            for (duringSetup in listOf(false, true)) {
                suspend fun failLater() {
                    CoroutineScope(currentCoroutineContext()).launch {
                        delay(10)
                        error("child failure")
                    }
                }
                val failure = assertFailsWith<DagExecutionException> {
                    dag("export") {
                        stage("fetch") {
                            Stage {
                                if (duringSetup) failLater()
                                work { if (!duringSetup) failLater() }
                            }
                        }
                    }.run()
                }
                val stage = failure.snapshot.root.child("fetch")
                assertEquals(Status.FAILED, stage.status)
                assertEquals(if (duringSetup) stage.path else stage.workerSnapshots.single().path, failure.snapshot.firstFailure?.path)
                if (!duringSetup) assertEquals(Status.FAILED, stage.workerSnapshots.single().status)
            }
        }

    @Test
    fun `concurrent failures during cancellation preserve both exceptions without cycles`() =
        runTest {
            supervisorScope {
                val first = IllegalStateException("first")
                val second = InternalError("second")
                val run = dag("export") {
                    stage("slow") {
                        work {
                            onCleanup { delay(100) }
                            try {
                                awaitCancellation()
                            } finally {
                                throw first
                            }
                        }
                    }
                    stage("fast") {
                        work {
                            try {
                                awaitCancellation()
                            } finally {
                                throw second
                            }
                        }
                    }
                }.start(this)
                testScheduler.runCurrent()
                run.cancel()
                val thrown = assertFailsWith<DagExecutionException> { run.await() }
                val primary = assertIs<IllegalStateException>(thrown.cause)
                assertEquals("first", run.snapshot().firstFailure?.message)
                assertEquals("first", primary.message)
                assertEquals("second", assertIs<InternalError>(primary.suppressed.single()).message)
                assertTrue(primary.suppressed.none { primary in it.suppressed })
            }
        }

    @Test
    fun `worker and initialization failures cancel siblings before cleanup and keep the first cause`() =
        runTest {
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
    fun `cancellation during cleanup skips normal queue validation and discards once`() =
        runTest {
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
                            if (!duringWorker) onCleanup { cleanup() }
                            work {
                                sent.await()
                                if (duringWorker) onCleanup { cleanup() }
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
                if (duringWorker) {
                    assertEquals(
                        Status.CANCELLED,
                        snapshot.root
                            .child("sink")
                            .workerSnapshots
                            .single()
                            .status,
                    )
                }
                assertEquals(listOf(42), discarded)
            }
        }

    @Test
    fun `each run cleans up its workers before closing shared resources in reverse order`() =
        runTest {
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
    fun `invalid wiring never acquires resources`() {
        var acquired = false
        assertFailsWith<IllegalArgumentException> {
            dag("invalid") {
                resource { acquired = true }
                val items = channel<Int>("items")
                stage("read") {
                    to(items)
                    Stage {
                        acquired = true
                        work {}
                    }
                }
            }
        }
        assertEquals(false, acquired)
    }

    @Test
    fun `initialization timeout cleans up partial state without starting workers`() =
        runTest {
            var closed = false
            val failure = assertFailsWith<DagExecutionException> {
                dag("export") {
                    stage("fetch", workers = 2) {
                        Stage {
                            onCleanup {
                                delay(10)
                                closed = true
                            }
                            onCleanup { error("close failed") }
                            withTimeout(5) { awaitCancellation() }
                        }
                    }
                }.run()
            }
            assertTrue(closed)
            val primary = assertIs<NodeExecutionException>(failure.cause)
            assertEquals(
                failure.snapshot.root
                    .child("fetch")
                    .path,
                primary.path,
            )
            assertEquals(
                "export/fetch",
                failure.snapshot.firstFailure
                    ?.path
                    ?.format(),
            )
            assertEquals(
                "dag:export/stage:fetch",
                failure.snapshot.cleanupFailures.first
                    ?.path
                    ?.format(includeTypes = true),
            )
            assertTrue(
                failure.snapshot.root
                    .child("fetch")
                    .workerSnapshots
                    .all { it.status == Status.CANCELLED },
            )
        }

    @Test
    fun `cleanup failures do not replace the worker failure or skip remaining callbacks`() =
        runTest {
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
            assertEquals(
                "fatal",
                failure.cause
                    ?.suppressed
                    ?.single()
                    ?.message,
            )
            val cleanup = failure.snapshot.cleanupFailures
            assertEquals(2L, cleanup.count)
            assertEquals("local", cleanup.first?.message)
            assertEquals("dag:export/stage:fetch/worker:1", cleanup.fatal?.path?.format(includeTypes = true))
            assertTrue(failure.snapshot.format().contains("dag:export/stage:fetch/worker:1  java.lang.InternalError: fatal"))
        }

    @Test
    fun `await waits for suspending cleanup on cancellation`() =
        runTest {
            val events = mutableListOf<String>()
            val run = dag("export") {
                stage("fetch", workers = 2) {
                    Stage {
                        onCleanup {
                            delay(5)
                            events.add("stage")
                        }
                        work {
                            onCleanup {
                                delay(10)
                                events.add("worker")
                            }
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
    fun `batch releases every buffered item and records each failed discard`() =
        runTest {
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
                        if (it % 2 == 1) error("release $it")
                    }
                }
                stage("save") {
                    from(batches)
                    work { awaitCancellation() }
                }
            }.start(this)
            testScheduler.runCurrent()
            assertEquals(5L, run.snapshot().channel("items").received)
            run.cancel()
            assertFailsWith<CancellationException> { run.await() }
            assertEquals((1..5).toList(), released.sorted())
            val cleanup = run.snapshot().cleanupFailures
            assertEquals(3L, cleanup.count)
            assertEquals(setOf("release 1", "release 3", "release 5"), cleanup.entries.map { it.message }.toSet())
            assertTrue(cleanup.entries.all { it.path.format(includeTypes = true).startsWith("dag:export/stage:batch/worker:") })
        }

    @Test
    fun `cancelling a blocked timed flush releases the batch and the next item exactly once`() =
        runTest {
            val released = mutableListOf<Int>()
            val run = dag("export") {
                val items = channel<Int>("items", 0) { released.add(it) }
                val batches = channel<List<Int>>("batches", 0) { released.addAll(it) }
                stage("read") {
                    val output = to(items)
                    work {
                        output.send(1)
                        delay(2.seconds)
                        output.send(2)
                    }
                }
                stage("batch") {
                    Batch(from(items), to(batches), size = 3, maxWait = 1.seconds) { released.add(it) }
                }
                stage("save") {
                    from(batches)
                    work { awaitCancellation() }
                }
            }.start(this)
            delay(3.seconds)
            assertEquals(1, run.snapshot().channel("batches").pendingSends)
            run.cancel()
            assertFailsWith<CancellationException> { run.await() }
            assertEquals(listOf(1, 2), released.sorted())
        }

    @Test
    fun `a blocked final flush belongs only to the output channel`() =
        runTest {
            val discarded = mutableListOf<Int>()
            val undelivered = mutableListOf<List<Int>>()
            val run = dag("export") {
                val items = channel<Int>("items")
                val batches = channel<List<Int>>("batches", 1) { undelivered.add(it) }
                stage("read") { Generate(1..3, to(items)) }
                stage("batch") { Batch(from(items), to(batches), 2) { discarded.add(it) } }
                stage("save") {
                    from(batches)
                    work { awaitCancellation() }
                }
            }.start(this)
            testScheduler.runCurrent()
            assertEquals(1, run.snapshot().channel("batches").pendingSends)
            run.cancel()
            assertFailsWith<CancellationException> { run.await() }
            assertTrue(discarded.isEmpty())
            assertEquals(listOf(listOf(1, 2), listOf(3)), undelivered.sortedBy { it.first() })
        }
}
