package example

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.io.TempDir
import strom.DagExecution
import strom.DagExecutionException
import strom.Status
import java.net.URI
import java.nio.file.Path
import kotlin.io.path.listDirectoryEntries
import kotlin.io.path.name
import kotlin.io.path.readLines
import kotlin.io.path.writeLines
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class ExportTest {
    @Test
    fun `only misses reach the service and bad rows retain their origin`(
        @TempDir dir: Path,
    ) = runTest {
        val first = dir.resolve("a.txt").apply { writeLines(listOf("1", "bad", "2", "3")) }
        val second = dir.resolve("b.txt").apply { writeLines(listOf("4", "5", "6", "7", "2")) }
        val calls = mutableListOf<List<Int>>()
        val uploaded = mutableMapOf<String, List<String>>()
        Export(
            listOf(first, second),
            cache = mapOf(2 to "cached"),
            fetch = { ids ->
                calls.add(ids)
                delay(10)
                ids.filterNot { it == 6 }.associateWith { "product $it" }
            },
            upload = { file -> uploaded[file.name] = file.readLines() },
            fetchWorkers = 1,
        ).run(dir)

        assertEquals(listOf(listOf(1, 3, 4, 5), listOf(6, 7)), calls)
        assertEquals(listOf("a.txt:2 parse: invalid ID bad", "b.txt:3 fetch: unknown ID 6"), uploaded.remove("errors.log")?.sorted())
        assertEquals(listOf(2, 5), uploaded.values.map { it.size }.sorted())
        val expected = listOf("1\tproduct 1", "2\tcached", "2\tcached", "3\tproduct 3", "4\tproduct 4", "5\tproduct 5", "7\tproduct 7")
        assertEquals(expected, uploaded.values.flatten().sorted())
        assertEquals(setOf(first, second), dir.listDirectoryEntries().toSet())
    }

    @Test
    fun `cached partitions upload while fetch waits and the endpoint shows backpressure`(
        @TempDir dir: Path,
    ) = runTest {
        val input = dir.resolve("input").apply { writeLines((1..54).map(Int::toString)) }
        val release = CompletableDeferred<Unit>()
        val started = mutableListOf<String>()
        val export = Export(
            listOf(input),
            cache = (5..54).associateWith { "cached" },
            fetch = { ids ->
                release.await()
                ids.associateWith { "fetched" }
            },
            upload = { file ->
                started.add(file.name)
                release.await()
            },
            uploadWorkers = 2,
        )
        lateinit var execution: DagExecution
        val job = async { export.run(dir) { execution = it } }
        testScheduler.runCurrent()
        assertEquals(setOf("part-1.tsv", "part-2.tsv"), started.toSet())
        Monitor(execution).use { monitor ->
            fun snapshot() = URI(monitor.url).toURL().readText()
            val live = snapshot()
            assertTrue("catalog/resolve/fetch RUNNING" in live)
            assertTrue("catalog/upload RUNNING workers=2/2" in live)
            val state = execution.snapshot()
            val files = state.channel("files")
            assertTrue("capturedAt=" in live)
            assertTrue("lastProgressAt=${state.root.lastProgressAt}" in live)
            val line = live.lineSequence().single { it.startsWith("catalog/files ") }
            assertTrue("depth=2/2 pendingSends=1 pendingReceives=0" in line)
            assertTrue("pendingCleanup=0" in line)
            assertTrue("status=OPEN sent=4 received=2" in line)
            assertTrue("lastSentAt=${files.lastSentAt} lastReceivedAt=${files.lastReceivedAt}" in line)
            release.complete(Unit)
            job.await()
            val done = snapshot()
            assertTrue("catalog COMPLETED" in done)
            assertTrue("status=CLOSED sent=12 received=12" in done)
        }
        assertEquals(12, started.distinct().size) // 11 partitions and one error report
    }

    @Test
    fun `failed upload cancels the export and cleans queued files`(
        @TempDir dir: Path,
    ) = runTest {
        val input = dir.resolve("input").apply { writeLines(List(100) { "1" }) }
        lateinit var execution: DagExecution
        val export = Export(
            listOf(input),
            cache = mapOf(1 to "cached"),
            fetch = { error("unexpected miss") },
            upload = {
                delay(10)
                error("storage unavailable")
            },
            uploadWorkers = 1,
        )
        val failure = assertFailsWith<DagExecutionException> { export.run(dir) { execution = it } }
        assertEquals("storage unavailable", failure.cause?.message)
        val snapshot = failure.snapshot
        assertEquals(execution.id, snapshot.id)
        assertEquals("catalog/upload/worker-1", snapshot.firstFailure?.path?.format())
        assertEquals(Status.CANCELLED, snapshot.root.child("partition").status)
        assertEquals(listOf(input), dir.listDirectoryEntries())
    }
}
