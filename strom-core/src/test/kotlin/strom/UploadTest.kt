package strom

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import kotlin.io.path.deleteExisting
import kotlin.io.path.listDirectoryEntries
import kotlin.io.path.readText
import kotlin.io.path.writeText
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class UploadTest {
    @Test
    fun `two uploads start before the final writer finishes`(
        @TempDir dir: Path,
    ) = runTest {
        val releaseWriter = CompletableDeferred<Unit>()
        val releaseUploads = CompletableDeferred<Unit>()
        val started = mutableListOf<String>()
        val pipeline = dag("export") {
            val files = channel<Path>("files", 1)
            stage("results") {
                val ready = to(files)
                work {
                    for (id in 1..3) {
                        val path = dir.resolve("part-$id")
                        path.writeText("result $id")
                        ready.send(path)
                    }
                }
            }
            stage("errors") {
                val ready = to(files)
                work {
                    releaseWriter.await()
                    val path = dir.resolve("errors")
                    path.writeText("error report")
                    ready.send(path)
                }
            }
            stage("upload", workers = 2) {
                Upload(from(files)) { content ->
                    started.add(content)
                    releaseUploads.await()
                }
            }
        }

        val execution = pipeline.start(this)
        testScheduler.runCurrent()
        assertEquals(2, started.size)
        assertEquals(
            Status.COMPLETED,
            execution
                .snapshot()
                .root
                .child("results")
                .status,
        )
        assertEquals(ChannelStatus.OPEN, execution.snapshot().channel("files").status)
        releaseWriter.complete(Unit)
        releaseUploads.complete(Unit)
        execution.await()
        assertEquals(listOf("error report", "result 1", "result 2", "result 3"), started.sorted())
        assertTrue(dir.listDirectoryEntries().isEmpty())
    }

    @Test
    fun `failed upload deletes its temporary file and fails the run`(
        @TempDir dir: Path,
    ) = runTest {
        val file = dir.resolve("result")
        file.writeText("finished")
        val pipeline = dag("export") {
            val files = channel<Path>("files")
            stage("writer") { Generate(listOf(file), to(files)) }
            stage("upload") { Upload(from(files)) { error("upload failed") } }
        }
        val failure = assertFailsWith<DagExecutionException> { pipeline.run() }
        assertEquals("upload failed", failure.cause?.message)
        assertTrue(dir.listDirectoryEntries().isEmpty())
    }

    private class Upload(
        val files: Input<Path>,
        val upload: suspend (String) -> Unit,
    ) : Stage {
        override suspend fun StageScope.initialize(): Work =
            work {
                for (file in files) {
                    try {
                        upload(file.readText())
                    } finally {
                        file.deleteExisting()
                    }
                }
            }
    }
}
