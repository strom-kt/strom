package example

import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import strom.DagExecution
import strom.ExecutionRegistry
import strom.NodeSnapshot
import strom.monitor.StromMonitor
import java.net.InetSocketAddress
import kotlin.io.path.Path
import kotlin.io.path.copyTo
import kotlin.io.path.createDirectories
import kotlin.io.path.createDirectory
import kotlin.io.path.createTempDirectory
import kotlin.io.path.listDirectoryEntries
import kotlin.io.path.name
import kotlin.io.path.writeLines
import kotlin.time.Duration.Companion.minutes
import kotlin.time.TimeSource

fun main(args: Array<String>) = runBlocking(Dispatchers.IO) {
    require(args.size <= 2) {
        "Usage: export [fetchWorkers] [uploadWorkers]"
    }
    val directory = createTempDirectory(Path("build").createDirectories(), "catalog-")
    val uploads = directory.resolve("uploads").createDirectory()
    val productIds = 1..1000
    val inputs = productIds.chunked(100).mapIndexed { index, ids ->
        directory.resolve("input-$index.txt").apply {
            writeLines(ids.map(Int::toString) + "invalid")
        }
    }
    val export = Export(
        inputs,
        cache = productIds.filter { it % 2 == 0 }.associateWith {
            "Product $it"
        },
        fetch = { ids ->
            delay(1000)
            ids.filter {
                it % 13 != 0
            }.associateWith {
                "Product $it"
            }
        },
        upload = { file ->
            delay(1250)
            file.copyTo(uploads.resolve(file.name))
        },
        fetchWorkers = args.getOrNull(0)?.toInt() ?: 2,
        uploadWorkers = args.getOrNull(1)?.toInt() ?: 2,
    )
    println("Export directory: ${directory.toAbsolutePath()}")
    val registry = ExecutionRegistry()
    StromMonitor(registry).use { dashboard ->
        println("Strom Monitor: ${dashboard.url}")
        var monitor: Monitor? = null
        try {
            coroutineScope {
                export.run(directory, registry) { run ->
                    monitor = Monitor(run)
                    println("Execution: ${dashboard.url}executions/${run.id}")
                    println("Live snapshot: ${monitor.url}")
                    launch { showProgress(run) }
                }
            }
            println("Uploaded ${uploads.listDirectoryEntries().size} files")
        } finally {
            monitor?.close()
        }
        println("Inspect the finished execution for 3 minutes, or press Ctrl+C to exit.")
        delay(3.minutes)
    }
}

private suspend fun showProgress(run: DagExecution) {
    val console = System.console() ?: return
    val start = TimeSource.Monotonic.markNow()
    try {
        while (true) {
            val snapshot = run.snapshot()
            val read = snapshot.root.child("read").progress
            val total = read?.total ?: 0L
            val current = read?.current ?: 0L
            val filled = if (total > 0) (20 * current / total).toInt() else 0
            val bar = "#".repeat(filled).padEnd(20, '-')
            val uploaded = snapshot.root.child("upload").progress?.current ?: 0L
            val elapsed = start.elapsedNow()
            val rate = uploaded * 1000.0 / elapsed.inWholeMilliseconds.coerceAtLeast(1)
            console.format("\rRead [%s] %2d/%-2d | Uploaded %3d | avg %4.1f files/s | %ds",
                bar, current, total, uploaded, rate, elapsed.inWholeSeconds)
            if (snapshot.isFinal) break
            delay(500)
        }
    } finally {
        console.format("%n")
    }
}

class Monitor(private val run: DagExecution) : AutoCloseable {
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val url = "http://127.0.0.1:${server.address.port}/snapshot"

    init {
        server.createContext("/snapshot") { exchange ->
            exchange.use {
                val body = snapshotText().toByteArray()
                it.responseHeaders.set("Content-Type", "text/plain; charset=utf-8")
                it.responseHeaders.set("Cache-Control", "no-store")
                it.sendResponseHeaders(200, body.size.toLong())
                it.responseBody.write(body)
            }
        }
        server.start()
    }

    private fun snapshotText() = buildString {
        val snapshot = run.snapshot()
        appendLine("Execution ${snapshot.id} started ${snapshot.root.startedAt} capturedAt=${snapshot.capturedAt}")
        snapshot.firstFailure?.let {
            appendLine("Failure: ${it.path} ${it.exceptionType}: ${it.message}")
        }
        val cleanup = snapshot.cleanupFailures
        if (cleanup.count > 0) {
            appendLine("Cleanup failures: ${cleanup.count} (${cleanup.omitted} omitted)")
            for (entry in cleanup.entries) {
                appendLine("  ${entry.path} ${entry.exceptionType}: ${entry.message}")
            }
        }
        snapshot.cleanupFailures.fatal?.let {
            appendLine("Fatal cleanup error: ${it.path} ${it.exceptionType}: ${it.message}")
        }
        fun show(node: NodeSnapshot) {
            append("${node.path} ${node.status} workers=${node.activeWorkers}/${node.workers}")
            appendLine(" received=${node.received} emitted=${node.emitted} lastProgressAt=${node.lastProgressAt}")
            node.children.forEach(::show)
        }
        show(snapshot.root)
        appendLine()
        for (queue in snapshot.channels) {
            append("${queue.path} depth=${queue.estimatedDepth}/${queue.capacity} pendingSends=${queue.pendingSends}")
            append(" pendingReceives=${queue.pendingReceives} outstanding=${queue.outstanding}")
            append(" pendingCleanup=${queue.pendingCleanup} status=${queue.status}")
            append(" sent=${queue.sent} received=${queue.received}")
            appendLine(" lastSentAt=${queue.lastSentAt} lastReceivedAt=${queue.lastReceivedAt}")
        }
    }

    override fun close() = server.stop(0)
}
