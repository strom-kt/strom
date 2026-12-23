package example

import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import strom.DagExecution
import strom.NodeSnapshot
import java.net.InetSocketAddress
import kotlin.io.path.Path
import kotlin.io.path.copyTo
import kotlin.io.path.createDirectories
import kotlin.io.path.createDirectory
import kotlin.io.path.createTempDirectory
import kotlin.io.path.listDirectoryEntries
import kotlin.io.path.name
import kotlin.io.path.writeLines

fun main(args: Array<String>) = runBlocking(Dispatchers.IO) {
    require(args.size <= 2) {
        "Usage: export [fetchWorkers] [uploadWorkers]"
    }
    val directory = createTempDirectory(Path("build").createDirectories(), "catalog-")
    val uploads = directory.resolve("uploads").createDirectory()
    val inputs = (1..160).chunked(80).mapIndexed { index, ids ->
        directory.resolve("input-$index.txt").apply {
            writeLines(ids.map(Int::toString) + "invalid")
        }
    }
    val export = Export(
        inputs,
        cache = (2..160 step 2).associateWith {
            "Product $it"
        },
        fetch = { ids ->
            delay(800)
            ids.filter {
                it % 13 != 0
            }.associateWith {
                "Product $it"
            }
        },
        upload = { file ->
            delay(1000)
            file.copyTo(uploads.resolve(file.name))
        },
        fetchWorkers = args.getOrNull(0)?.toInt() ?: 2,
        uploadWorkers = args.getOrNull(1)?.toInt() ?: 2,
    )
    println("Export directory: ${directory.toAbsolutePath()}")
    var monitor: Monitor? = null
    try {
        export.run(directory) { run ->
            monitor = Monitor(run)
            println("Live snapshot: ${monitor.url}")
        }
        println("Uploaded ${uploads.listDirectoryEntries().size} files")
    } finally {
        monitor?.close()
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
