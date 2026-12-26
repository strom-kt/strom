package strom.monitor

import com.google.gson.JsonParser
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.test.runTest
import strom.ExecutionRegistry
import strom.dag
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

class StromMonitorTest {
    @Test
    fun `a blueprint is available until its last registered run expires`() = runTest {
        val registry = ExecutionRegistry(maxRetainedExecutions = 1)
        val release = CompletableDeferred<Unit>()
        val pipeline = dag("report") {
            stage("write") {
                work { release.await() }
            }
        }
        StromMonitor(registry).use { monitor ->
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
            assertFalse(JsonParser.parseString(get(detail).body()).asJsonObject["isFinal"].asBoolean)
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
