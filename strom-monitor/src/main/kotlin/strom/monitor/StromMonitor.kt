package strom.monitor

import com.google.gson.GsonBuilder
import com.google.gson.JsonPrimitive
import com.google.gson.JsonSerializer
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import strom.ExecutionRegistry
import java.net.InetSocketAddress
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

private val loopbackHost = Regex("""(?:127\.0\.0\.1|localhost|\[::1])(?::[0-9]{1,5})?""", RegexOption.IGNORE_CASE)

/** Read-only local dashboard. Close it to stop serving; the application owns the registry and runs. */
public class StromMonitor internal constructor(
    private val registry: ExecutionRegistry,
    port: Int,
    private val clock: TimeSource,
) : AutoCloseable {
    public constructor(registry: ExecutionRegistry, port: Int = 0) : this(registry, port, TimeSource.Monotonic)

    private val json = GsonBuilder().registerTypeAdapter(
        Instant::class.java, JsonSerializer<Instant> { instant, _, _ -> JsonPrimitive(instant.toString()) },
    ).create()
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", port), 0)
    private val requests = ThreadPoolExecutor(4, 4, 0L, TimeUnit.SECONDS, ArrayBlockingQueue(64))
    private val responses = linkedMapOf<UUID, Response>()

    private inner class Response(id: UUID, val isFinal: Boolean) {
        val created = clock.markNow()
        val body = lazy { registry.snapshot(id)?.let { json.toJson(it).toByteArray() } }
    }

    public val url: String = "http://127.0.0.1:${server.address.port}/"

    init {
        server.executor = requests
        server.createContext("/") { exchange -> exchange.use { it.serve() } }
        server.start()
    }

    private fun HttpExchange.serve() {
        // A local tunnel can change the port, but never accept arbitrary DNS names.
        if (requestHeaders["Host"]?.singleOrNull()?.matches(loopbackHost) != true) {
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
        if (path.startsWith("/api/executions/")) {
            val id = path.removePrefix("/api/executions/").toUuid()
            val body = id?.let { response(it)?.body?.value } ?: return sendResponseHeaders(404, -1)
            sendResponseHeaders(200, body.size.toLong())
            responseBody.use { it.write(body) }
        } else if (type == "application/json") {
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

    private fun String.toUuid(): UUID? = runCatching { UUID.fromString(this) }.getOrNull()

    // Only select the shared lazy value under lock. Other runs can be sampled and encoded in parallel.
    private fun response(id: UUID): Response? = synchronized(responses) {
        val summary = registry.summary(id) ?: return null
        responses.values.removeIf { it.body.isInitialized() && it.created.elapsedNow() >= 1.seconds }
        responses[id]?.takeIf { it.isFinal == summary.isFinal }?.let { return it }
        if (responses.size >= 32) responses.remove(responses.keys.first())
        Response(id, summary.isFinal).also { responses[id] = it }
    }

    private fun lookup(path: String): Any? {
        if (path == "/api/executions") return registry.summaries().map { run ->
            mapOf(
                "id" to run.id, "blueprint" to run.topology.id, "name" to run.topology.name,
                "status" to run.status, "startedAt" to run.startedAt, "finishedAt" to run.finishedAt,
                "capturedAt" to run.capturedAt, "isFinal" to run.isFinal,
                "hasCleanupFailures" to (run.cleanupFailures.count > 0 || run.cleanupFailures.fatal != null),
            )
        }
        if (!path.startsWith("/api/blueprints/")) return null
        val id = path.removePrefix("/api/blueprints/").toUuid() ?: return null
        return registry.summaries().firstOrNull { it.topology.id == id }?.topology?.let {
            mapOf("topology" to it, "mermaid" to it.toMermaid())
        }
    }

    override fun close() {
        server.stop(0)
        requests.shutdownNow()
        synchronized(responses) { responses.clear() }
    }
}
