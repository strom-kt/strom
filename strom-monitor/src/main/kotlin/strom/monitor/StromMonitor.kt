package strom.monitor

import com.google.gson.GsonBuilder
import com.google.gson.JsonPrimitive
import com.google.gson.JsonSerializer
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import strom.ExecutionRegistry
import strom.ExecutionSnapshot
import java.net.InetSocketAddress
import java.time.Instant
import java.util.UUID

/** Read-only local dashboard. Close it to stop serving; the application owns the registry and runs. */
public class StromMonitor(private val registry: ExecutionRegistry, port: Int = 0) : AutoCloseable {
    private val json = GsonBuilder().registerTypeAdapter(
        Instant::class.java, JsonSerializer<Instant> { instant, _, _ -> JsonPrimitive(instant.toString()) },
    ).create()
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", port), 0)
    private val host = "127.0.0.1:${server.address.port}"
    public val url: String = "http://$host/"

    init {
        server.createContext("/") { exchange -> exchange.use { it.serve() } }
        server.start()
    }

    private fun HttpExchange.serve() {
        if (requestHeaders.getFirst("Host")?.removeSuffix(":80") != host.removeSuffix(":80")) {
            return sendResponseHeaders(403, -1)
        }
        if (requestMethod != "GET") return sendResponseHeaders(405, -1)
        responseHeaders.set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
        responseHeaders.set("X-Content-Type-Options", "nosniff")
        responseHeaders.set("Cache-Control", "no-store")
        val path = when (requestURI.path.substringBeforeLast('/')) {
            "/executions", "/blueprints" -> "/"
            else -> requestURI.path
        }
        val type = when (path) {
            "/", "/executions", "/blueprints" -> "text/html"
            "/monitor.css" -> "text/css"
            "/monitor.js", "/mermaid.min.js" -> "text/javascript"
            else -> "application/json"
        }
        responseHeaders.set("Content-Type", "$type; charset=utf-8")
        if (type == "application/json") {
            val result = lookup(path) ?: return sendResponseHeaders(404, -1)
            sendResponseHeaders(200, 0)
            responseBody.bufferedWriter(Charsets.UTF_8).use { json.toJson(result, it) }
        } else {
            val name = if (type == "text/html") "index.html" else path.drop(1)
            val asset = StromMonitor::class.java.getResourceAsStream(name) ?: return sendResponseHeaders(404, -1)
            asset.use {
                sendResponseHeaders(200, 0)
                it.copyTo(responseBody)
            }
        }
    }

    private fun lookup(path: String): Any? {
        if (path == "/api/executions") return executions().map { run ->
            mapOf(
                "id" to run.id, "blueprint" to run.topology.id, "name" to run.topology.name,
                "status" to run.root.status, "startedAt" to run.root.startedAt, "finishedAt" to run.root.finishedAt,
                "capturedAt" to run.capturedAt, "isFinal" to run.isFinal,
                "hasCleanupFailures" to (run.cleanupFailures.count > 0 || run.cleanupFailures.fatal != null),
            )
        }
        val id = runCatching { UUID.fromString(path.substringAfterLast('/')) }.getOrNull() ?: return null
        return when (path.substringBeforeLast('/')) {
            "/api/executions" -> registry.snapshot(id)
            "/api/blueprints" -> executions().firstOrNull { it.topology.id == id }?.topology?.let {
                mapOf("topology" to it, "mermaid" to it.toMermaid())
            }
            else -> null
        }
    }

    private fun executions(): List<ExecutionSnapshot> {
        val running = registry.runningSnapshots()
        // A run can finish between reads. Prefer its final snapshot in that case.
        return (registry.finishedSnapshots() + running).distinctBy { it.id }
    }

    override fun close(): Unit = server.stop(0)
}
