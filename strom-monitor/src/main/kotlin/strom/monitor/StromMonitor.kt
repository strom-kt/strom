package strom.monitor

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import strom.ExecutionRegistry
import java.net.InetSocketAddress
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.time.TimeSource

private val loopbackHost = Regex("""(?:127\.0\.0\.1|localhost|\[::1])(?::[0-9]{1,5})?""", RegexOption.IGNORE_CASE)

/** Read-only local dashboard. Close it to stop serving; the application owns the registry and runs. */
public class StromMonitor internal constructor(
    registry: ExecutionRegistry,
    port: Int,
    clock: TimeSource,
) : AutoCloseable {
    /** Starts listening on `127.0.0.1` immediately. Pass zero to let the OS choose a port and read [url]. */
    public constructor(registry: ExecutionRegistry, port: Int = 0) : this(registry, port, TimeSource.Monotonic)

    private val dashboard = StromDashboard(registry, "/", clock)
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", port), 0)
    private val requests = ThreadPoolExecutor(4, 4, 0L, TimeUnit.SECONDS, ArrayBlockingQueue(64))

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
        val response = dashboard.get(requestURI.path)
        response.headers.forEach(responseHeaders::set)
        sendResponseHeaders(response.status, response.body.size.toLong())
        responseBody.use { it.write(response.body) }
    }

    override fun close() {
        server.stop(0)
        requests.shutdownNow()
        dashboard.clearCache()
    }
}
