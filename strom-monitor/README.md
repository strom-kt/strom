# Strom Monitor

Strom Monitor is a read-only browser view of an application's `ExecutionRegistry`.
It runs in the application JVM and serves Mermaid locally. You don't need a CDN,
database or separate frontend installation.

In this catalog export, the `files` channel holds two files and a sender is
waiting for `upload` to make room. The [finished run](#inspect-a-finished-run)
shows whether that was a brief pause or a persistent bottleneck.

![Live catalog export with throughput on the graph and one pending send on the full files channel](screenshots/catalog-live.png)

## Try the catalog export

From the repository root on JDK 17, run:

```sh
./gradlew :example:installDist
./example/build/install/example/bin/example 2 1
```

In a terminal, one line refreshes every half second. The bar tracks input files
read. The upload count and average files per second track completed uploads,
which can continue after the bar fills. Redirected output omits the live line.

Open the printed **Execution** URL. Select `read` to [track files read](#inspect-stage-progress)
or the `files` channel to see whether uploads are keeping up.
The example processes 1,000 product IDs and simulates a one-second
fetch per batch and a 1.25-second upload per file. With one upload worker the
export takes about four minutes, enough time to watch senders waiting for space.
After a successful export, the dashboard stays open for three minutes. Switch
to **Throughput** or **Bottlenecks** to inspect the result. Press Ctrl+C to exit early.
The backpressure and bottleneck screenshots use shorter simulated delays, so the rates will differ.

## Monitor your own pipelines

Add `strom-monitor` to `build.gradle.kts`. It includes `strom-core`.

```kotlin
dependencies {
    implementation("io.github.strom-kt:strom-monitor:0.4.0")
}
```

Create one monitor for the lifetime of
your application and pass its registry to `pipeline.start(scope, registry)` or
`pipeline.run(registry)`. You can share a registry with `strom-micrometer`.

```kotlin
import strom.Dag
import strom.ExecutionRegistry
import strom.monitor.StromMonitor

suspend fun runExports(pipeline: Dag) {
    val registry = ExecutionRegistry()
    StromMonitor(registry).use { monitor ->
        println(monitor.url)
        repeat(3) {
            pipeline.run(registry)
        }
    }
}
```

The server binds to `127.0.0.1` on a free port by default. Use
`StromMonitor(registry, port = 8080)` for a fixed port. A local tunnel can use
a different port. For example, if you forward local port 9000 to the monitor's
port 8080, open `http://localhost:9000/`. The monitor accepts only `localhost`,
`127.0.0.1` and `[::1]` in the Host header. It still listens on IPv4 loopback only.

Anyone with local access can read names and failure messages. The monitor has
no authentication; don't expose it publicly. Closing it leaves executions and
the registry alone.

## Use your own web server

**Unreleased (0.5.0-SNAPSHOT).** Use `StromDashboard` instead of `StromMonitor`
to serve the same UI and JSON API on an existing server. It opens no port,
starts no threads and needs no `close()`. Share one instance across requests
so viewers share the snapshot cache.

The browser loads Mermaid only when it needs a diagram. It can reuse scripts
and styles for a year because their URLs change with their contents. HTML and
API responses use `Cache-Control: no-store`. Preserve these headers when embedding.

**Protect the entire mount**, including `/api`, with your application's access
controls. The embedded dashboard relies on your server for authentication,
authorization and Host checks. Failure messages can contain sensitive data.

Route GET requests for `/ops/strom` and everything below it to `dashboard.get`.
Pass the full browser-visible path without the query string. If a proxy strips
a prefix, restore it before calling `get`. Forward the status, all headers and
the raw bytes, including for 404 responses. Both examples assume the application
runs at `/` and uses the same registry as your pipelines.

### Spring Boot (Spring MVC)

```kotlin
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController
import strom.ExecutionRegistry
import strom.monitor.StromDashboard

@RestController
class MonitorController(registry: ExecutionRegistry) {
    private val dashboard = StromDashboard(registry, mountPath = "/ops/strom")

    @GetMapping("/ops/strom", "/ops/strom/**")
    fun get(request: HttpServletRequest, response: HttpServletResponse) {
        val result = dashboard.get(request.requestURI)
        response.status = result.status
        result.headers.forEach(response::setHeader)
        response.outputStream.write(result.body)
    }
}
```

### Ktor

```kotlin
import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import strom.ExecutionRegistry
import strom.monitor.StromDashboard

fun Route.monitor(registry: ExecutionRegistry) {
    val dashboard = StromDashboard(registry, mountPath = "/ops/strom")
    get("/ops/strom/{path...}") {
        val path = call.request.path()
        val result = withContext(Dispatchers.Default) { dashboard.get(path) }
        for ((name, value) in result.headers) {
            if (name != HttpHeaders.ContentType) call.response.header(name, value)
        }
        call.respondBytes(
            result.body,
            ContentType.parse(result.headers.getValue(HttpHeaders.ContentType)),
            HttpStatusCode.fromValue(result.status),
        )
    }
}
```

## Inspect an execution or blueprint

- **Executions** shows active runs first. Select **Include finished** for retained
  successes, failures and cancellations. Select a name or ID for the execution
  diagram, or **View blueprint** for the static configuration. The
  browser refreshes every two seconds until it receives the final snapshot.
  If a request times out after ten seconds, the browser retries. Connection
  notices leave the last snapshot's execution and cleanup errors visible.
- **Blueprints** groups runs by declaration ID, even when names match. Select a
  name for the static diagram, Mermaid source and all its registered runs.
- Select a stage to inspect workers and pending operations. Select a channel for
  producers, consumers, estimated depth and pending cleanup. Orange means a sender
  is waiting. A single snapshot cannot tell you whether the pipeline is stuck.

The monitor takes live snapshots only when someone requests execution details.
Lists and blueprint pages use registry summaries. Viewers of the same execution
share a response for up to one second. Completion and eviction take effect on
the next request, even within that second. Other snapshot consumers such as
Micrometer sample independently.

Execution diagrams show how many messages per second each stage receives (`in`)
and emits (`out`) across all workers and ports. A batch counts as one message,
so a stage grouping 20 items at a time might show `100 in · 5 out`. Once a
stage finishes, its live rates disappear. Select it to see counts and
rates for each input and output. If the stage finished without transferring
anything, the inspector shows when it finished instead of a last transfer time.

Each running worker shows the time since its last transfer or, before its first
transfer, the time since it started. Compare workers in the same stage: one may
be waiting on an HTTP request while the others keep moving. A long gap can also
mean the worker is processing a large batch.

Channels show their receive rate until they close and drain. Select a channel
to compare send and receive rates, even after it closes.

The first and final snapshots show averages over the run so far. Between them,
the monitor divides counter changes by the time between snapshots. After four
seconds without an update, live rates and dots disappear. They return when two
consecutive snapshots are at most four seconds apart. `—` means there is no
usable interval. `0` means no transfers during the interval.
Blueprint diagrams keep the configured worker counts and channel capacities.

Moving dots indicate recent transfers, not individual messages. Higher rates
add dots rather than speeding them up: one below 10 messages/s, two from 10,
three from 100 and four from 1,000. Short arrows show fewer dots to keep them
apart. Idle arrows show none. Each arrow uses
the change in its own port's counter. On the first snapshot, the monitor uses
the channel's last transfer time only when that end has a single stage.
Shared endpoints start animating after the second snapshot.
Reduced motion disables the dots. Finished runs and blueprints stay still.

## Inspect stage progress

**Unreleased (0.5.0-SNAPSHOT).** A stage that [reports progress](../strom-core/README.md#how-much-work-is-left)
with `addProgress()` shows the count across all workers. Until the stage calls
`setProgressTotal`, the monitor shows no percentage, bar or remaining count.

Select a stage to see the current count and any reported total. Here `read`
has finished 2 of 10 files. The 20% bar measures files read, while `23.2 out`
counts rows emitted per second. Neither tells you how many uploads have finished.

![The read stage shows 20% progress and the inspector shows 8 files remaining](screenshots/catalog-progress.png)

The bar stops at full even when the percentage exceeds 100%. For a zero total,
the diagram shows counts instead of a percentage. The finished **Status** view
keeps the last report, even after failure or cancellation.

## Inspect a finished run

Choose **Include finished** and open an execution. The summary shows cleanup
callback counts, their combined time and any recorded errors. Concurrent
callbacks can add up to more than wall-clock time.

- **Status** shows how each stage and channel ended.
- **Throughput** shows average rates over the whole execution.
- **Bottlenecks** labels each stage and buffer with its largest share of time.
  Select one for durations and percentages. Look for a full input buffer and
  an empty output buffer around a stage that spends most of its time processing.
  That's a place to investigate, not proof of a bottleneck.

In **Bottlenecks**, stage percentages combine worker time, excluding cleanup. Sending and receiving
include scheduling time. Processing includes external I/O. Buffer occupancy is
estimated; rendezvous channels have no buffer. Strom records these totals even
when the dashboard is closed.

In the catalog run above, `files` was full for an estimated 99.2% of the run
and `upload` spent 99.9% of its time processing. Try a second upload worker
with `--args="2 2"` and compare the export duration and buffer occupancy.

![Bottlenecks view of the completed catalog export showing the files buffer full for 25 seconds](screenshots/catalog-bottlenecks.png)

## Diagnose a failure

The monitor lists the first execution failure separately from cleanup errors.
In this example, `upload` failed with HTTP 503. Its cleanup callback then failed
to remove a temporary file. The two paths identify where each error occurred.

![Failed orders execution showing the upload error, the cleanup error and the failed worker](screenshots/orders-failure.png)

## How long are runs available?

The monitor keeps no separate history. A blueprint appears with its first
registered run and disappears when the registry no longer holds any of its runs.
By default the registry keeps the latest 1,000 finished runs in memory for up
to seven days. Restarting the application clears that history.
