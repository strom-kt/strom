package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.coroutines.ContinuationInterceptor
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ExecutionTest {
    @Test
    fun `each run inherits its caller unless the DAG selects a dispatcher`() =
        runTest {
            val caller = currentCoroutineContext()[ContinuationInterceptor]
            val other = StandardTestDispatcher(testScheduler)
            val seen = mutableListOf<ContinuationInterceptor?>()
            val pipeline = dag("export") {
                dag("nested") {
                    stage("write") {
                        work { seen.add(currentCoroutineContext()[ContinuationInterceptor]) }
                    }
                }
            }
            pipeline.run()
            withContext(other) { pipeline.start(this).await() }
            assertEquals(listOf(caller, other), seen)
        }

    @Test
    fun `dispatcher overrides preserve cancellation and cleanup ownership`() =
        runTest {
            val root = StandardTestDispatcher(testScheduler)
            val nested = StandardTestDispatcher(testScheduler)
            val writer = StandardTestDispatcher(testScheduler)
            val sent = CompletableDeferred<Unit>()
            val events = mutableListOf<Pair<String, ContinuationInterceptor?>>()

            suspend fun record(event: String) {
                events.add(event to currentCoroutineContext()[ContinuationInterceptor])
            }
            val pipeline = dag("export", dispatcher = root) {
                resource { onCleanup { record("root") } }
                dag("save", dispatcher = nested) {
                    resource { onCleanup { record("nested") } }
                    val rowsChannel = channel<Int>("rows") { record("release $it") }
                    stage("read") {
                        val rows = to(rowsChannel)
                        work {
                            record("read")
                            rows.send(42)
                            sent.complete(Unit)
                        }
                    }
                    stage("write", dispatcher = writer) {
                        from(rowsChannel)
                        Stage {
                            record("initialize")
                            onCleanup { record("stage") }
                            work {
                                onCleanup { record("worker") }
                                sent.await()
                                record("write")
                                awaitCancellation()
                            }
                        }
                    }
                }
            }
            val execution = pipeline.start(this)
            testScheduler.runCurrent()
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            assertEquals(
                mapOf<String, ContinuationInterceptor?>(
                    "read" to nested,
                    "initialize" to writer,
                    "write" to writer,
                    "worker" to writer,
                    "stage" to writer,
                    "release 42" to nested,
                    "nested" to nested,
                    "root" to root,
                ),
                events.toMap(),
            )
            assertEquals(listOf("worker", "stage", "release 42", "nested", "root"), events.takeLast(5).map { it.first })
        }

    @Test
    fun `worker names distinguish concurrent runs and cleanup cannot overwrite the first failure`() =
        runTest {
            val names = mutableListOf<String>()
            val cleanupAttempts = mutableSetOf<String>()
            val pipeline = dag("export") {
                val ready = CompletableDeferred<Unit>()
                dag("resolve") {
                    stage("fetch", workers = 2, dispatcher = StandardTestDispatcher(testScheduler)) {
                        work {
                            val name = currentCoroutineContext()[CoroutineName]!!.name
                            names.add(name)
                            if (name.endsWith("/worker-2")) {
                                ready.await()
                                error("fetch failed")
                            }
                            ready.complete(Unit)
                            try {
                                awaitCancellation()
                            } finally {
                                cleanupAttempts.add(name)
                                error("cleanup failed")
                            }
                        }
                    }
                }
            }
            supervisorScope {
                val runs = List(2) { pipeline.start(this) }
                for (run in runs) {
                    val thrown = assertFailsWith<DagExecutionException> { run.await() }
                    assertEquals("fetch failed", assertIs<IllegalStateException>(thrown.cause).message)
                    val snapshot = thrown.snapshot
                    assertEquals(run.id, snapshot.id)
                    assertEquals(snapshot.format(), thrown.message)
                    val failure = assertNotNull(snapshot.firstFailure)
                    assertEquals("export/resolve/fetch/worker-2", failure.path.format())
                    assertEquals("dag:export/dag:resolve/stage:fetch/worker:2", failure.path.format(includeTypes = true))
                    assertEquals(PathSegment(NodeType.WORKER, "2"), failure.path.last)
                    assertEquals(
                        listOf(NodeType.DAG, NodeType.DAG, NodeType.STAGE, NodeType.WORKER),
                        failure.path.segments.map { it.type },
                    )
                    val stage = snapshot.root.child("resolve").child("fetch")
                    assertEquals(stage.path, failure.path.parent)
                    assertEquals(stage.workerSnapshots[1].path, failure.path)
                    assertEquals("fetch failed", failure.message)
                    assertEquals(IllegalStateException::class.java.name, failure.exceptionType)
                    assertTrue("${failure.path}  java.lang.IllegalStateException: fetch failed" in snapshot.format())
                    assertTrue("${run.id}/${failure.path}" in names)
                    assertTrue("${run.id}/export/resolve/fetch/worker-1" in cleanupAttempts)
                }
                assertEquals(4, names.toSet().size)
            }
        }

    @Test
    fun `a worker timeout fails the stage and preserves the timeout cause`() =
        runTest {
            val pipeline = dag("export") {
                dag("resolve") {
                    stage("fetch") { work { withTimeout(10) { awaitCancellation() } } }
                }
            }
            supervisorScope {
                val execution = pipeline.start(this)
                val thrown = assertFailsWith<DagExecutionException> { execution.await() }
                val failure = assertIs<NodeExecutionException>(thrown.cause)
                assertTrue(failure.cause is TimeoutCancellationException)
                assertEquals("export/resolve/fetch", failure.path.format())
                assertEquals(NodeType.STAGE, failure.path.last.type)
                assertEquals(TimeoutCancellationException::class.java.name, execution.snapshot().firstFailure?.exceptionType)
                val root = execution.snapshot().root
                assertEquals(Status.FAILED, root.status)
                assertEquals(Status.FAILED, root.child("resolve").child("fetch").status)
            }
        }

    @Test
    fun `a required child timing out on the last item fails its stage`() =
        runTest {
            val pipeline = dag("export") {
                val items = channel<Int>("items")
                stage("produce") { Generate(listOf(1), to(items)) }
                stage("fetch") {
                    val input = from(items)
                    work {
                        coroutineScope {
                            async {
                                for (item in input) withTimeout(10) { delay(100) }
                            }.await()
                        }
                    }
                }
            }
            val thrown = assertFailsWith<DagExecutionException> { pipeline.run() }
            val failure = assertIs<NodeExecutionException>(thrown.cause)
            assertEquals("export/fetch", failure.path.format())
            assertEquals(NodeType.STAGE, failure.path.last.type)
            assertTrue(failure.cause is TimeoutCancellationException)
        }

    @Test
    fun `returning early fails a blocked sender`() =
        runTest {
            checkAbandonedQueue(capacity = 0)
        }

    @Test
    fun `returning early fails even after the producer closed a buffered queue`() =
        runTest {
            checkAbandonedQueue(capacity = 10)
        }

    private suspend fun checkAbandonedQueue(capacity: Int) {
        val pipeline = dag("export") {
            val queue = channel<Int>("items", capacity)
            stage("produce") { Generate(1..10, to(queue)) }
            stage("takeOne") {
                val input = from(queue)
                work {
                    delay(10)
                    for (item in input) break
                }
            }
        }
        supervisorScope {
            val execution = pipeline.start(this)
            val thrown = assertFailsWith<DagExecutionException> { withTimeout(1000) { execution.await() } }
            val failure = assertIs<AbandonedChannelException>(thrown.cause)
            assertEquals("export/items", failure.path.format())
            assertEquals(execution.snapshot().channel("items").path, failure.path)
            assertEquals(NodeType.CHANNEL, failure.path.last.type)
            if (capacity == 10) {
                val origin = assertNotNull(execution.snapshot().firstFailure)
                assertEquals("export/takeOne", origin.path.format())
                assertEquals(NodeType.STAGE, origin.path.last.type)
            }
        }
    }

    @Test
    fun `a consumer can finish while its producer cleans up but cannot miss a later send`() =
        runTest {
            fun pipeline(sendAgain: Boolean) =
                dag("export") {
                    val queue = channel<Int>("items", 1)
                    stage("produce") {
                        val output = to(queue)
                        work {
                            output.send(1)
                            delay(10)
                            if (sendAgain) output.send(2)
                        }
                    }
                    stage("takeOne") {
                        val input = from(queue)
                        work { for (item in input) break }
                    }
                }
            pipeline(false).run()
            supervisorScope {
                val execution = pipeline(true).start(this)
                val thrown = assertFailsWith<DagExecutionException> { execution.await() }
                val failure = assertIs<AbandonedChannelException>(thrown.cause)
                assertEquals("export/items", failure.path.format())
                assertEquals(execution.snapshot().channel("items").path, failure.path)
                assertEquals(0L, execution.snapshot().channel("items").outstanding)
            }
        }

    @Test
    fun `concurrent runs have independent queues and expose backpressure`() =
        runTest {
            val release = CompletableDeferred<Unit>()
            val values = mutableListOf<Int>()
            val pipeline = dag("export") {
                val queue = channel<Int>("queue", 1)
                stage("read") { Generate(1..3, to(queue)) }
                stage("write") {
                    val input = from(queue)
                    work {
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
            assertEquals(2L, live.channel("queue").outstanding)
            first.cancel()
            assertFailsWith<CancellationException> { first.await() }
            assertEquals(Status.CANCELLED, first.snapshot().root.status)
            assertNull(first.snapshot().firstFailure)
            assertEquals(ChannelStatus.CANCELLED, first.snapshot().channel("queue").status)
            assertEquals(0L, first.snapshot().channel("queue").outstanding)
            assertEquals(ChannelStatus.OPEN, second.snapshot().channel("queue").status)
            release.complete(Unit)
            second.await()
            assertEquals(listOf(1, 2, 3), values)
            val done = second.snapshot()
            assertNull(done.firstFailure)
            assertEquals(Status.COMPLETED, done.root.status)
            assertNotNull(done.root.finishedAt)
            assertEquals(3L, done.root.child("write").received)
            assertEquals(0, done.channel("queue").pendingSends)
            assertEquals(0L, done.channel("queue").outstanding)
        }

    @Test
    fun `nested failure cancels blocked upstream but a supervised sibling survives`() =
        runTest {
            val release = CompletableDeferred<Unit>()
            val bad = dag("broken") {
                val queue = channel<Int>("queue", 0)
                stage("read") { Generate(1..10, to(queue)) }
                dag("process") {
                    stage("fail") {
                        val input = from(queue)
                        work { for (value in input) error("bad $value") }
                    }
                }
            }
            val good = dag("healthy") { stage("wait") { work { release.await() } } }
            supervisorScope {
                val sibling = good.start(this)
                val failed = bad.start(this)
                assertEquals("bad 1", assertFailsWith<DagExecutionException> { failed.await() }.cause?.message)
                val snapshot = failed.snapshot()
                assertEquals(Status.FAILED, snapshot.root.status)
                assertEquals(
                    Status.FAILED,
                    snapshot.root
                        .child("process")
                        .child("fail")
                        .status,
                )
                assertEquals(Status.CANCELLED, snapshot.root.child("read").status)
                assertEquals(ChannelStatus.CANCELLED, snapshot.channel("queue").status)
                release.complete(Unit)
                sibling.await()
            }
        }

    @Test
    fun `parent cancellation reaches nested workers`() =
        runTest {
            lateinit var execution: DagExecution
            val parent = launch {
                execution = dag("outer") {
                    dag("inner") { stage("wait", workers = 3) { work { awaitCancellation() } } }
                }.start(this)
            }
            testScheduler.runCurrent()
            assertEquals(
                3,
                execution
                    .snapshot()
                    .root
                    .child("inner")
                    .child("wait")
                    .activeWorkers,
            )
            parent.cancel()
            parent.join()
            val worker = execution
                .snapshot()
                .root
                .child("inner")
                .child("wait")
            assertEquals(0, worker.activeWorkers)
            assertEquals(Status.CANCELLED, worker.status)
        }

    @Test
    fun `merge drains both inputs concurrently even if the second produces first`() =
        runTest {
            val values = mutableListOf<Int>()
            dag("merge") {
                val left = channel<Int>("left", 0)
                val right = channel<Int>("right", 0)
                val merged = channel<Int>("merged", 1)
                stage("split") {
                    val a = to(left)
                    val b = to(right)
                    work {
                        b.send(2)
                        a.send(1)
                    }
                }
                stage("merge") {
                    val inputs = listOf(from(left), from(right))
                    val output = to(merged)
                    work {
                        coroutineScope {
                            inputs
                                .map { input ->
                                    async { for (item in input) output.send(item) }
                                }.awaitAll()
                        }
                    }
                }
                stage("store") { Collect(from(merged), values) }
            }.run()
            assertEquals(listOf(1, 2), values.sorted())
        }

    @Test
    fun `parallel producers close the queue only after every worker finishes`() =
        runTest {
            val values = mutableListOf<Int>()
            val pipeline = dag("parallel") {
                val input = channel<Int>("input", 2)
                val output = channel<Int>("output", 2)
                stage("first") { Generate(1..1000, to(input)) }
                stage("second") { Generate(1001..2000, to(input)) }
                stage("forward", workers = 8) {
                    val source = from(input)
                    val target = to(output)
                    work { for (item in source) target.send(item) }
                }
                stage("store") { Collect(from(output), values) }
            }
            withContext(Dispatchers.Default) {
                val execution = pipeline.start(this)
                execution.await()
                assertEquals(
                    2000L,
                    execution
                        .snapshot()
                        .root
                        .child("forward")
                        .emitted,
                )
            }
            assertEquals((1..2000).toList(), values.sorted())
        }

    @Test
    fun `a stage can run a separate DAG without adding it to its parent topology`() =
        runTest {
            val values = mutableListOf<Int>()
            val outer = dag("outer") {
                stage("process") {
                    val inner = strom.dag("inner") {
                        stage("save") { work { values.add(42) } }
                    }
                    work { inner.run() }
                }
            }.start(this)
            outer.await()
            assertEquals(listOf(42), values)
            val snapshot = outer.snapshot()
            assertEquals(listOf("outer/process"), snapshot.root.children.map { it.path.format() })
            val child = assertFailsWith<NoSuchElementException> { snapshot.root.child("inner") }
            assertTrue("outer/inner" in child.message.orEmpty())
            val channel = assertFailsWith<NoSuchElementException> { snapshot.channel("missing") }
            assertTrue("outer/missing" in channel.message.orEmpty())
        }

    @Test
    fun `Kotlin run executes immediately in the factory and each worker`() =
        runTest {
            val events = mutableListOf<String>()
            dag("export") {
                stage("save", workers = 2) {
                    run { events.add("wire") }
                    work { run { events.add("save") } }
                }
            }.run()
            assertEquals(listOf("wire", "save", "save"), events)
        }

    @Test
    fun `separate runs report the original timeout at each calling worker`() =
        runTest {
            val download = dag("import") {
                stage("download") { work { withTimeout(10) { awaitCancellation() } } }
            }
            val process = dag("export") { stage("process") { work { download.run() } } }
            val outer = assertFailsWith<DagExecutionException> { process.run() }
            val inner = assertIs<DagExecutionException>(outer.cause)
            val stage = assertIs<NodeExecutionException>(inner.cause)
            assertEquals(
                inner.snapshot.root
                    .child("download")
                    .path,
                stage.path,
            )
            val timeout = assertIs<TimeoutCancellationException>(stage.cause)
            val original = assertNotNull(inner.snapshot.firstFailure)
            val reported = assertNotNull(outer.snapshot.firstFailure)
            assertEquals("import/download/worker-1", original.path.format())
            assertEquals("export/process/worker-1", reported.path.format())
            assertEquals(timeout.javaClass.name, reported.exceptionType)
            assertEquals(original.message, reported.message)
            assertTrue(outer.snapshot.format().contains("${timeout.javaClass.name}: ${original.message}"))
        }

    @Test
    fun `separate DAG failures keep both snapshots without embedding the inner report`() =
        runTest {
            val inner = dag("inner") { stage("save") { work { error("disk full\r\nretry later") } } }
            val outer = dag("outer") { stage("process") { work { inner.run() } } }
            val thrown = assertFailsWith<DagExecutionException> { outer.run() }
            val nested = assertIs<DagExecutionException>(thrown.cause)
            assertEquals(
                "inner/save/worker-1",
                nested.snapshot.firstFailure
                    ?.path
                    ?.format(),
            )
            val cause = assertIs<IllegalStateException>(nested.cause)
            val failure = assertNotNull(thrown.snapshot.firstFailure)
            assertEquals("outer/process/worker-1", failure.path.format())
            assertEquals(cause.javaClass.name, failure.exceptionType)
            assertEquals(cause.message, failure.message)
            assertEquals(
                "  outer/process/worker-1  java.lang.IllegalStateException: disk full\n    retry later",
                thrown.message?.substringAfter("First failure\n"),
            )
        }

    @Test
    fun `duplicate ports are rejected within a stage in either direction`() {
        for (duplicateInput in listOf(true, false)) {
            val failure = assertFailsWith<IllegalArgumentException> {
                dag("export") {
                    val items = channel<Int>("items")
                    stage("read") {
                        to(items)
                        if (!duplicateInput) to(items)
                        work {}
                    }
                    stage("save") {
                        from(items)
                        if (duplicateInput) from(items)
                        work {}
                    }
                }
            }
            val stage = if (duplicateInput) "save" else "read"
            assertTrue("export/$stage" in failure.message.orEmpty())
            assertTrue("export/items" in failure.message.orEmpty())
        }
    }

    @Test
    fun `extra cleanup workers require an undelivered callback`() {
        val failure = assertFailsWith<IllegalArgumentException> {
            dag("export") {
                val items = channel<Int>("items", cleanupWorkers = 2)
                stage("read") {
                    to(items)
                    work {}
                }
                stage("save") {
                    from(items)
                    work {}
                }
            }
        }
        assertTrue("onUndelivered" in failure.message.orEmpty())
    }

    @Test
    fun `a stage factory cannot discard inline work or define it twice`() {
        for (anotherInline in listOf(true, false)) {
            val failure = assertFailsWith<IllegalArgumentException> {
                dag("export") {
                    stage("save") {
                        work {}
                        if (anotherInline) work {} else Stage { work {} }
                    }
                }
            }
            assertTrue("export/save" in failure.message.orEmpty())
        }
    }

    @Test
    fun `conditional work and reusable stages are selected at declaration`() =
        runTest {
            val calls = mutableListOf<String>()
            val reusable = Stage { work { calls.add("save") } }

            fun export() =
                dag("export") {
                    stage("save") {
                        if (calls.isEmpty()) work { calls.add("preview") } else reusable
                    }
                }
            val preview = export()
            preview.run()
            preview.run()
            export().run()
            assertEquals(listOf("preview", "preview", "save"), calls)
        }

    @Test
    fun `duplicate work in initialization fails before workers start and cleans up`() =
        runTest {
            val calls = mutableListOf<String>()
            val pipeline = dag("export") {
                stage("save") {
                    Stage {
                        onCleanup { calls.add("cleanup") }
                        work { calls.add("first") }
                        work { calls.add("second") }
                    }
                }
            }
            val failure = assertFailsWith<DagExecutionException> { pipeline.run() }
            assertTrue("export/save" in assertIs<IllegalArgumentException>(failure.cause).message.orEmpty())
            assertEquals(listOf("cleanup"), calls)
        }

    @Test
    fun `cycle diagnostics exclude the path leading to a nested self loop`() {
        val failure = assertFailsWith<IllegalArgumentException> {
            dag("export") {
                val items = channel<Int>("items")
                stage("source") {
                    to(items)
                    work {}
                }
                dag("nested") {
                    val retry = channel<Int>("retry")
                    stage("fetch") {
                        from(items)
                        from(retry)
                        to(retry)
                        work {}
                    }
                }
            }
        }
        assertEquals(
            "Cycle detected: stage:export/nested/fetch → channel:export/nested/retry → stage:export/nested/fetch",
            failure.message,
        )
    }

    @Test
    fun `caught nested DAG failure prevents partial execution but not a fresh declaration`() =
        runTest {
            val missing = IllegalStateException("missing configuration")
            val events = mutableListOf<String>()

            fun export(configured: Boolean) =
                dag("export") {
                    try {
                        dag("optional") {
                            stage("upload") {
                                Stage {
                                    events.add("initialize")
                                    work { events.add("upload") }
                                }
                            }
                            if (!configured) throw missing
                        }
                    } catch (e: IllegalStateException) {
                        assertTrue(e === missing)
                    }
                }
            val failure = assertFailsWith<IllegalStateException> { export(configured = false) }
            assertTrue(failure.cause === missing)
            assertTrue("export/optional" in failure.message.orEmpty())
            assertTrue(events.isEmpty())
            export(configured = true).run()
            assertEquals(listOf("initialize", "upload"), events)
        }

    @Test
    fun `first caught stage failure takes precedence over later declarations and dangling ports`() {
        val missing = IllegalArgumentException("missing configuration")
        val failure = assertFailsWith<IllegalStateException> {
            dag("export") {
                dag("nested") {
                    val items = channel<Int>("items")
                    assertFailsWith<IllegalArgumentException> {
                        stage("read") {
                            to(items)
                            throw missing
                        }
                    }
                }
                assertFailsWith<IllegalArgumentException> { channel<Int>("invalid", capacity = -1) }
            }
        }
        assertTrue(failure.cause === missing)
        assertTrue("export/nested/read" in failure.message.orEmpty())
    }

    @Test
    fun `caught channel declaration failure invalidates even an otherwise valid graph`() {
        val failure = assertFailsWith<IllegalStateException> {
            dag("export") {
                assertFailsWith<IllegalArgumentException> { channel<Int>("files", capacity = -1) }
            }
        }
        assertTrue("export/files" in failure.message.orEmpty())
        assertIs<IllegalArgumentException>(failure.cause)
    }

    @Test
    fun `invalid wiring fails at declaration`() {
        val failure = assertFailsWith<IllegalArgumentException> {
            dag("export") { channel<Int>("bad/name") }
        }
        assertTrue("bad/name" in failure.message.orEmpty())
        val loop = assertFailsWith<IllegalArgumentException> {
            dag("cycle") {
                val a = channel<Int>("a")
                val b = channel<Int>("b")
                stage("one") {
                    from(a)
                    to(b)
                    work { error("started") }
                }
                stage("two") {
                    from(b)
                    to(a)
                    work { error("started") }
                }
            }
        }
        assertEquals(
            "Cycle detected: stage:cycle/two → channel:cycle/a → stage:cycle/one → channel:cycle/b → stage:cycle/two",
            loop.message,
        )
        assertFailsWith<IllegalArgumentException> {
            dag("dangling") {
                val queue = channel<Int>("queue")
                stage("read") { Generate(1..10, to(queue)) }
            }
        }
    }
}
