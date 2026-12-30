package strom.monitor

import com.google.gson.GsonBuilder
import com.google.gson.JsonPrimitive
import com.google.gson.JsonSerializer
import strom.CleanupFailures
import strom.ExecutionRegistry
import strom.Failure
import strom.StromPath
import java.security.MessageDigest
import java.time.Instant
import java.util.HexFormat
import java.util.UUID
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

private object Assets {
    private val files = listOf("monitor.css", "monitor.js", "mermaid.min.js").associate { name ->
        val bytes = checkNotNull(javaClass.getResource(name)).readBytes()
        val hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
        "/assets/$hash/$name" to bytes
    }
    val template = files.keys.fold(checkNotNull(javaClass.getResource("index.html")).readText()) { html, path ->
        html.replace("{{${path.substringAfterLast('/')}}}", path)
    }

    fun read(path: String): ByteArray? = files[path]?.copyOf()
}

/** Forward [status], [headers] (including Content-Type) and the raw [body] to the HTTP client. */
public class DashboardResponse internal constructor(
    public val status: Int,
    public val headers: Map<String, String>,
    public val body: ByteArray,
)

/**
 * Read-only dashboard without a listener. Share one instance across requests.
 * The host application must authorize all routes, including the JSON API and assets.
 */
public class StromDashboard internal constructor(
    private val registry: ExecutionRegistry,
    mountPath: String,
    private val clock: TimeSource,
) {
    /** [mountPath] is the browser-visible path, for example `/ops/strom`. */
    public constructor(registry: ExecutionRegistry, mountPath: String = "/") :
        this(registry, mountPath, TimeSource.Monotonic)

    private val prefix = mountPath.removeSuffix("/")

    init {
        require(mountPath.startsWith('/') && prefix.matches(Regex("(/[-a-zA-Z0-9_]+)*"))) {
            "Expected an absolute mount path with letters, digits, hyphens or underscores in each segment"
        }
    }

    private val json = GsonBuilder()
        .registerTypeAdapter(Instant::class.java, JsonSerializer<Instant> { instant, _, _ -> JsonPrimitive(instant.toString()) })
        .registerTypeAdapter(StromPath::class.java, JsonSerializer<StromPath> { path, _, _ -> JsonPrimitive(path.format()) })
        .registerTypeAdapter(
            CleanupFailures::class.java,
            JsonSerializer<CleanupFailures> { cleanup, _, context ->
                fun entry(failure: Failure) =
                    context.serialize(failure).asJsonObject.apply {
                        addProperty("path", failure.path.format(includeTypes = true))
                    }
                context.serialize(
                    mapOf(
                        "count" to cleanup.count,
                        "entries" to cleanup.entries.map(::entry),
                        "fatal" to cleanup.fatal?.let(::entry),
                    ),
                )
            },
        ).create()
    private val responses = linkedMapOf<UUID, Response>()
    private val page by lazy { Assets.template.replace("{{mount}}", prefix) }

    private inner class Response(
        id: UUID,
        val isFinal: Boolean,
    ) {
        val created = clock.markNow()
        val body = lazy { registry.snapshot(id)?.let { json.toJson(it).toByteArray() } }
    }

    /**
     * Handles a GET with the full path, including the mount path but excluding the query string.
     * Snapshot capture and JSON encoding run synchronously. Call off the server's event loop.
     * Concurrent viewers can share a recent response for the same execution.
     */
    public fun get(path: String): DashboardResponse {
        if (path != prefix && !path.startsWith("$prefix/")) return reply("text/plain", null)
        val route = path.removePrefix(prefix)
        return when {
            route == "" || route == "/" || route == "/executions" || route == "/blueprints" ||
                route.substringBeforeLast('/') in listOf("/executions", "/blueprints") -> {
                reply("text/html", page.toByteArray())
            }

            route.startsWith("/assets/") -> {
                val type = if (route.endsWith(".css")) "text/css" else "text/javascript"
                reply(type, Assets.read(route), immutable = true)
            }

            route.startsWith("/api/executions/") -> {
                val id = route.removePrefix("/api/executions/").toUuid()
                reply("application/json", id?.let { response(it)?.body?.value?.copyOf() })
            }

            else -> {
                reply("application/json", lookup(route)?.let { json.toJson(it).toByteArray() })
            }
        }
    }

    private fun reply(
        type: String,
        body: ByteArray?,
        immutable: Boolean = false,
    ) = DashboardResponse(
        if (body == null) 404 else 200,
        mapOf(
            "Content-Type" to "$type; charset=utf-8",
            "Content-Security-Policy" to "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'",
            "X-Content-Type-Options" to "nosniff",
            "Cache-Control" to if (immutable && body != null) "private, max-age=31536000, immutable" else "no-store",
        ),
        body ?: byteArrayOf(),
    )

    private fun String.toUuid(): UUID? = runCatching { UUID.fromString(this) }.getOrNull()

    // Only select the shared lazy value under lock. Other runs can be sampled and encoded in parallel.
    private fun response(id: UUID): Response? =
        synchronized(responses) {
            val summary = registry.summary(id) ?: return null
            responses.values.removeIf { it.body.isInitialized() && it.created.elapsedNow() >= 1.seconds }
            responses[id]?.takeIf { it.isFinal == summary.isFinal }?.let { return it }
            if (responses.size >= 32) responses.remove(responses.keys.first())
            Response(id, summary.isFinal).also { responses[id] = it }
        }

    private fun lookup(path: String): Any? {
        if (path == "/api/executions") {
            return registry.summaries().map { run ->
                mapOf(
                    "id" to run.id,
                    "blueprint" to run.topology.id,
                    "name" to run.topology.name,
                    "status" to run.status,
                    "startedAt" to run.startedAt,
                    "finishedAt" to run.finishedAt,
                    "capturedAt" to run.capturedAt,
                    "isFinal" to run.isFinal,
                    "hasCleanupFailures" to (run.cleanupFailures.count > 0 || run.cleanupFailures.fatal != null),
                )
            }
        }
        if (!path.startsWith("/api/blueprints/")) return null
        val id = path.removePrefix("/api/blueprints/").toUuid() ?: return null
        return registry.summaries().firstOrNull { it.topology.id == id }?.topology?.let {
            mapOf("topology" to it, "mermaid" to it.toMermaid())
        }
    }

    internal fun clearCache(): Unit = synchronized(responses) { responses.clear() }
}
