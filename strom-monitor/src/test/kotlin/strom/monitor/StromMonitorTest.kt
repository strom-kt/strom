package strom.monitor

import com.google.gson.JsonParser
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.test.runTest
import strom.ExecutionRegistry
import strom.dag
import java.net.Socket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse.BodyHandlers
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TestTimeSource

class StromMonitorTest {
    @Test
    fun `embedded routes stay under the mount and callers cannot change cached snapshots`() = runTest {
        val registry = ExecutionRegistry()
        val dashboard = StromDashboard(registry, "/ops/strom/")
        val run = dag("report") { stage("write") { work {} } }.start(this, registry)
        run.await()
        for (path in listOf("/ops/strom", "/ops/strom/", "/ops/strom/executions/${run.id}")) {
            val page = dashboard.get(path)
            assertEquals(200, page.status)
            assertContains(page.headers.getValue("Content-Security-Policy"), "frame-ancestors 'none'")
            assertContains(page.body.decodeToString(), "src=\"/ops/strom/monitor.js\"")
            assertContains(page.body.decodeToString(), "href=\"/ops/strom/blueprints\"")
        }
        assertEquals("text/css; charset=utf-8", dashboard.get("/ops/strom/monitor.css").headers["Content-Type"])
        val path = "/ops/strom/api/executions/${run.id}"
        val detail = dashboard.get(path)
        assertEquals("no-store", detail.headers["Cache-Control"])
        val original = detail.body.decodeToString()
        assertContains(original, run.id.toString())
        detail.body.fill(0)
        assertEquals(original, dashboard.get(path).body.decodeToString())
        for (outside in listOf("/api/executions", "/ops/strom2/api/executions", "/ops/strom/../monitor.js")) {
            assertEquals(404, dashboard.get(outside).status)
        }
        assertFailsWith<IllegalArgumentException> { StromDashboard(registry, "//another-host") }
    }

    @Test
    fun `a stalled client does not block requests through loopback ports`() {
        StromMonitor(ExecutionRegistry()).use { monitor ->
            val port = URI(monitor.url).port
            fun connect() = Socket("127.0.0.1", port).apply { soTimeout = 3000 }
            fun status(host: String) = connect().use { socket ->
                socket.getOutputStream().write("GET / HTTP/1.1\r\nHost: $host\r\nConnection: close\r\n\r\n".toByteArray())
                socket.getInputStream().bufferedReader().readLine().split(' ')[1].toInt()
            }
            connect().use { stalled ->
                stalled.getOutputStream().write("GET / HTTP/1.1\r\n".toByteArray())
                assertEquals(200, status("127.0.0.1:$port"))
                assertEquals(200, status("localhost:9000"))
                assertEquals(200, status("127.0.0.1:9000"))
                assertEquals(200, status("[::1]"))
                assertEquals(403, status("localhost.example:$port"))
                assertEquals(403, status("127.0.0.1:9000@example.org"))
            }
        }
    }

    @Test
    fun `viewers share a live response until refresh, completion or eviction`() = runTest {
        val registry = ExecutionRegistry(maxRetainedExecutions = 1)
        val clock = TestTimeSource()
        val release = CompletableDeferred<Unit>()
        val pipeline = dag("report") {
            stage("write") {
                work { release.await() }
            }
        }
        StromMonitor(registry, 0, clock).use { monitor ->
            val client = HttpClient.newHttpClient()
            fun get(path: String) = client.send(
                HttpRequest.newBuilder(URI(monitor.url + path)).build(), BodyHandlers.ofString(),
            )
            val blueprint = "api/blueprints/${pipeline.id}"
            assertContains(get("").body(), "/mermaid.min.js")
            assertEquals(200, get("mermaid.min.js").statusCode())
            assertEquals(404, get(blueprint).statusCode())
            val execution = pipeline.start(this, registry)
            testScheduler.runCurrent()
            for (page in listOf("executions", "executions/${execution.id}", "blueprints", "blueprints/${pipeline.id}")) {
                assertContains(get(page).body(), "/monitor.js")
            }
            val row = JsonParser.parseString(get("api/executions").body()).asJsonArray.single().asJsonObject
            assertEquals(execution.id.toString(), row["id"].asString)
            assertEquals(pipeline.id.toString(), row["blueprint"].asString)
            assertEquals("RUNNING", row["status"].asString)
            assertFalse(row["hasCleanupFailures"].asBoolean)
            val detail = "api/executions/${execution.id}"
            val viewers = List(8) {
                client.sendAsync(HttpRequest.newBuilder(URI(monitor.url + detail)).build(), BodyHandlers.ofString())
            }
            val shared = viewers.map { it.join().body() }.distinct().single()
            assertFalse(JsonParser.parseString(shared).asJsonObject["isFinal"].asBoolean)
            clock += 999.milliseconds
            assertEquals(shared, get(detail).body())
            clock += 1.milliseconds
            assertTrue(shared != get(detail).body())
            release.complete(Unit)
            execution.await()
            assertEquals(pipeline.toMermaid(), JsonParser.parseString(get(blueprint).body()).asJsonObject["mermaid"].asString)
            val completed = JsonParser.parseString(get(detail).body()).asJsonObject
            assertTrue(completed["isFinal"].asBoolean)
            assertEquals("COMPLETED", completed["root"].asJsonObject["status"].asString)
            assertFailsWith<InternalError> {
                dag("report") { stage("other") { work { onCleanup { throw InternalError("cleanup") } } } }.run(registry)
            }
            val failed = JsonParser.parseString(get("api/executions").body()).asJsonArray.single().asJsonObject
            assertTrue(failed["isFinal"].asBoolean)
            assertTrue(failed["hasCleanupFailures"].asBoolean)
            assertEquals(404, get(detail).statusCode())
            assertEquals(404, get(blueprint).statusCode())
        }
    }
}
