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

class BlueprintTest {
    @Test
    fun `a sibling resource error identifies the declaration and the reader`() = runTest {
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
        assertEquals("export/upload/worker-1", failure.snapshot.firstFailure?.path)
    }

    @Test
    fun `overlapping runs share wiring but isolate queues and resources`() = runTest {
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
        assertEquals(topology, pipeline.format())
    }

    @Test
    fun `failed resource setup rolls back in reverse order and allows a fresh run`() = runTest {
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
        assertEquals("export/nested", failure.snapshot.firstFailure?.path)
        assertEquals("cannot open output", failure.cause?.message)
        assertEquals(listOf("flush", "second", "first"), events)
        fail = false
        events.clear()
        pipeline.run()
        assertEquals(listOf("input-output", "flush", "second", "first"), events)
    }

    @Test
    fun `undelivered items use their DAG resource before it closes`() = runTest {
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
