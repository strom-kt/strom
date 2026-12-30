package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.test.runTest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertSame

class BlueprintTest {
    @Test
    fun `workers share one progress count per stage execution`() =
        runTest {
            val pipeline = dag("export", dispatcher = Dispatchers.Default) {
                stage("read", workers = 10) {
                    Stage {
                        setProgressTotal(0)
                        work {
                            repeat(1_000) { addProgress() }
                            setProgressTotal(9_000)
                        }
                    }
                }
                stage("other") { work {} }
            }
            val runs = List(4) { pipeline.start(this) }
            for (run in runs) {
                val root = run.await().root
                assertEquals(Progress(10_000, 9_000), root.child("read").progress)
                assertEquals(null, root.child("other").progress)
                assertEquals(null, root.progress)
            }
        }

    @Test
    fun `adding or revising a total preserves progress through cancellation`() =
        runTest {
            val resume = CompletableDeferred<Unit>()
            val run = dag("export") {
                stage("read") {
                    work {
                        addProgress(2)
                        resume.await()
                        assertFailsWith<IllegalArgumentException> { setProgressTotal(-1) }
                        setProgressTotal(10)
                        assertFailsWith<IllegalArgumentException> { addProgress(-1) }
                        addProgress(5)
                        setProgressTotal(12)
                        awaitCancellation()
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            val before = run.snapshot()
            resume.complete(Unit)
            testScheduler.runCurrent()
            run.cancel()
            assertFailsWith<CancellationException> { run.await() }
            assertEquals(Progress(2, null), before.root.child("read").progress)
            assertEquals(
                Progress(7, 12),
                run
                    .snapshot()
                    .root
                    .child("read")
                    .progress,
            )
        }

    @Test
    fun `reporting zero work distinguishes unknown and zero totals`() =
        runTest {
            val root = dag("empty") {
                stage("unknown") { work { addProgress(0) } }
                stage("known") { work { setProgressTotal(0) } }
            }.run().root
            assertEquals(Progress(0, null), root.child("unknown").progress)
            assertEquals(Progress(0, 0), root.child("known").progress)
        }

    @Test
    fun `topology distinguishes same-name declarations and same-path stages and channels`() =
        runTest {
            fun declare() =
                dag("export") {
                    val rowsChannel = channel<Int>("rows", capacity = 0)
                    dag("nested") {
                        stage("read \"data\"\nend") {
                            to(rowsChannel)
                            work {}
                        }
                    }
                    stage("rows") {
                        from(rowsChannel)
                        work {}
                    }
                }
            val pipeline = declare()
            val other = declare()
            assertNotEquals(pipeline.id, other.id)
            assertEquals(pipeline.id, pipeline.run().topology.id)
            assertSame(pipeline.topology, pipeline.run().topology)
            val route = pipeline.topology.channels.single()
            assertEquals(listOf("export/nested/read \"data\"\nend"), route.producers.map { it.format() })
            assertEquals(listOf("export/rows"), route.consumers.map { it.format() })
            assertEquals(
                listOf(
                    pipeline.topology.root.children
                        .last()
                        .path,
                ),
                route.consumers,
            )
            assertEquals(
                setOf(route.path),
                setOf(
                    other.topology.channels
                        .single()
                        .path,
                ),
            )
            assertFailsWith<UnsupportedOperationException> { (route.path.segments as MutableList<*>).clear() }
            assertEquals(pipeline.topology.root.path, route.path.parent)
            assertEquals(null, pipeline.topology.root.path.parent)
            val diagram = pipeline.toMermaid()
            assertEquals(diagram, other.toMermaid())
            assertContains(diagram, "read #34;data#34; end")
            assertContains(diagram, "s0 --> c0")
            assertContains(diagram, "c0 --> s1")
        }

    @Test
    fun `a sibling resource error identifies the declaration and the reader`() =
        runTest {
            val pipeline = dag("export") {
                lateinit var client: Resource<String>
                stage("download") {
                    client = resource { "client" }
                    work {}
                }
                stage("upload") {
                    work { client.value }
                }
            }
            val failure = assertFailsWith<DagExecutionException> { pipeline.run() }
            assertContains(failure.cause?.message.orEmpty(), "dag:export/stage:download")
            assertEquals(
                "export/upload/worker-1",
                failure.snapshot.firstFailure
                    ?.path
                    ?.format(),
            )
        }

    @Test
    fun `overlapping runs share wiring but isolate queues and resources`() =
        runTest {
            val runs = 8
            val ready = CompletableDeferred<Unit>()
            val opened = AtomicInteger()
            val totals = ConcurrentHashMap<Int, Int>()
            var declarations = 0
            val pipeline = dag("export", dispatcher = Dispatchers.Default) {
                val id = resource {
                    val number = opened.incrementAndGet()
                    if (number == runs) ready.complete(Unit)
                    ready.await()
                    number
                }
                val rowsChannel = channel<Int>("rows", capacity = 2)
                dag("nested") {
                    stage("read") {
                        declarations++
                        val rows = to(rowsChannel)
                        work { repeat(17) { rows.send(id.value) } }
                    }
                }
                stage("write", workers = 3) {
                    val rows = from(rowsChannel)
                    val count = resource {
                        val counter = AtomicInteger()
                        onCleanup { totals[id.value] = counter.get() }
                        counter
                    }
                    work {
                        for (row in rows) {
                            check(row == id.value)
                            count.value.incrementAndGet()
                        }
                    }
                }
            }
            val topology = pipeline.format()
            assertContains(topology, "export/nested/read → export/rows (capacity=2) → export/write")
            assertContains(topology, "stage write (workers=3)")
            assertEquals(0, opened.get())
            val results = List(runs) { async { pipeline.run() } }.awaitAll()
            assertEquals(1, declarations)
            assertEquals((1..runs).associateWith { 17 }, totals)
            assertEquals(List(runs) { 17L }, results.map { it.channel("rows").received })
            assertEquals(List(runs) { 17L }, results.map { it.root.child("write").receivedByChannel[it.channel("rows").path] })
            assertEquals(topology, pipeline.format())
        }

    @Test
    fun `port counts distinguish producers sharing channels and sum across workers`() =
        runTest {
            val pipeline = dag("export") {
                val rows = channel<Int>("rows", capacity = 8)
                val errors = channel<Int>("errors", capacity = 8)
                stage("fetch", workers = 2) {
                    val rejected = to(errors)
                    val accepted = to(rows)
                    work {
                        accepted.send(1)
                        accepted.send(2)
                        rejected.send(3)
                    }
                }
                stage("lookup") {
                    val hits = to(rows)
                    to(errors)
                    work { hits.send(4) }
                }
                stage("write") {
                    val rejected = from(errors)
                    val accepted = from(rows)
                    work {
                        for (row in accepted) Unit
                        for (error in rejected) Unit
                    }
                }
            }
            val snapshot = pipeline.run()
            val root = snapshot.root
            val rowsPath = snapshot.channel("rows").path
            val errorsPath = snapshot.channel("errors").path
            assertEquals(mapOf(rowsPath to 4L, errorsPath to 2L), root.child("fetch").emittedByChannel)
            assertEquals(6L, root.child("fetch").emitted)
            assertEquals(mapOf(rowsPath to 1L, errorsPath to 0L), root.child("lookup").emittedByChannel)
            assertEquals(mapOf(rowsPath to 5L, errorsPath to 2L), root.child("write").receivedByChannel)
            assertEquals(7L, root.child("write").received)
        }

    @Test
    fun `failed resource setup rolls back in reverse order and allows a fresh run`() =
        runTest {
            val events = mutableListOf<String>()
            var fail = true
            val pipeline = dag("export") {
                dag("nested") {
                    val first = resource {
                        onCleanup { events.add("first") }
                        "input"
                    }
                    val second = resource {
                        onCleanup { events.add("second") }
                        onCleanup { events.add("flush") }
                        if (fail) error("cannot open output")
                        first.value + "-output"
                    }
                    stage("write") {
                        Stage {
                            val name = second.value
                            work { events.add(name) }
                        }
                    }
                }
            }
            val failure = assertFailsWith<DagExecutionException> { pipeline.run() }
            assertEquals(
                "export/nested",
                failure.snapshot.firstFailure
                    ?.path
                    ?.format(),
            )
            assertEquals("cannot open output", failure.cause?.message)
            assertEquals(listOf("flush", "second", "first"), events)
            fail = false
            events.clear()
            pipeline.run()
            assertEquals(listOf("input-output", "flush", "second", "first"), events)
        }

    @Test
    fun `undelivered items use their DAG resource before it closes`() =
        runTest {
            val events = mutableListOf<String>()
            val sent = CompletableDeferred<Unit>()
            val pipeline = dag("export") {
                val directory = resource {
                    onCleanup { events.add("close") }
                    "staging"
                }
                val filesChannel = channel<String>("files") { events.add("${directory.value}/$it") }
                stage("write") {
                    val files = to(filesChannel)
                    work {
                        files.send("part")
                        sent.complete(Unit)
                    }
                }
                stage("upload") {
                    from(filesChannel)
                    work { awaitCancellation() }
                }
            }
            val execution = pipeline.start(this)
            sent.await()
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            assertEquals(listOf("staging/part", "close"), events)
        }
}
