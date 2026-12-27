# Strom

[![strom-core on Maven Central](https://img.shields.io/maven-central/v/io.github.strom-kt/strom-core?label=strom-core)](https://central.sonatype.com/artifact/io.github.strom-kt/strom-core)
[![strom-micrometer on Maven Central](https://img.shields.io/maven-central/v/io.github.strom-kt/strom-micrometer?label=strom-micrometer)](https://central.sonatype.com/artifact/io.github.strom-kt/strom-micrometer)
[![strom-monitor on Maven Central](https://img.shields.io/maven-central/v/io.github.strom-kt/strom-monitor?label=strom-monitor)](https://central.sonatype.com/artifact/io.github.strom-kt/strom-monitor)
[![Build](https://github.com/strom-kt/strom/actions/workflows/build.yml/badge.svg)](https://github.com/strom-kt/strom/actions/workflows/build.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/strom-kt/strom/blob/main/LICENSE)

Strom is a Kotlin library for processing large datasets in stages. It prioritizes
throughput over low latency for individual items. For example, you can stream
millions of product IDs from a database, fetch details over HTTP and write the
results in batches without loading the whole catalog into memory.

Connect stages with typed, bounded channels to form a directed acyclic graph
(DAG). Tune each stage independently: run more workers to overlap HTTP requests,
adjust batch sizes for database writes and choose how much to buffer between
stages. When a buffer fills, producers suspend until consumers make room.
This backpressure lets each stage run as fast as downstream capacity allows.

Strom runs the graph in your Kotlin coroutine scope. You can [choose a dispatcher](strom-core/README.md#choose-a-dispatcher)
for a whole DAG or a single stage. Execution snapshots help you find bottlenecks
without a separate execution engine or monitoring backend.

`pipeline.toMermaid()` generates a flowchart without running the DAG.
The optional [Strom Monitor](strom-monitor/README.md) shows the same graph with
live throughput. Select a stage or channel for worker counts or queue depths.
After the run, inspect where workers spent their time and which buffers filled up.

## Execution guarantees

- `dag()` wires and [validates the graph](strom-core/README.md#what-does-strom-check-before-execution) synchronously, once. `pipeline.format()` shows the topology without starting a run.
- Strom never runs a partially built graph. If a stage, channel or nested DAG declaration throws, catching the exception outside that declaration cannot make the graph runnable.
- Strom reports cycles by stage and channel. Even an acyclic graph can [deadlock when reading multiple inputs](strom-core/README.md#how-do-i-merge-inputs-safely).
- Each execution reuses the immutable topology with fresh queues and initializes each stage once before its workers start. [Where you create mutable state](strom-core/README.md#where-should-mutable-state-live) determines which workers and runs share it.
- Declare a [per-run resource](strom-core/README.md#dag-stage-and-worker-cleanup) in `dag` or `stage`. Cleanup runs from workers up through stages and DAGs.
- Workers compete for items. Each delivered item goes to one consumer, even when several stages read from the same channel.
- A full buffer suspends sends until space becomes available. After all producers finish successfully, Strom closes the channel so consumers can drain it.
- An unhandled worker failure cancels the rest of the execution, including nested DAGs. Cancellation does not guarantee a final drain.
- Execution snapshots expose queue depths, pending operations, worker transfer counts and the first failure Strom observed.
- If a cleanup callback throws, Strom records the failure in `snapshot.cleanupFailures` and continues with the remaining callbacks. Ordinary cleanup exceptions can occur even on successful runs.

## Installation

Strom requires Java 17 or later. To install it from Maven Central, add this to `build.gradle.kts`:

```kotlin
dependencies {
    implementation("io.github.strom-kt:strom-core:0.4.0")
}
```

For a local dashboard or Micrometer metrics, choose either or both dependencies
below. Each includes `strom-core`, so you can omit the separate core dependency.

```kotlin
dependencies {
    implementation("io.github.strom-kt:strom-monitor:0.4.0")
    implementation("io.github.strom-kt:strom-micrometer:0.4.0")
}
```

**Unreleased (0.5.0-SNAPSHOT):** This checkout also supports [timed batches](strom-core/README.md#how-long-does-a-batch-wait),
[stage progress](strom-core/README.md#how-much-work-is-left) and
[serving the dashboard from your own server](strom-monitor/README.md#use-your-own-web-server). These APIs aren't in 0.4.0.
To see progress locally, [run the catalog example](strom-monitor/README.md#try-the-catalog-export).

## 1. Example: Simple DAG with 2 stages and 1 channel

`read` sends three product IDs to `save`, which simulates a database write
for each ID. Both stages share `idsChannel`. Each names its end `ids`: `to(idsChannel)`
for sending and `from(idsChannel)` for receiving. `work` defines what each worker does.

```kotlin
import kotlinx.coroutines.delay
import strom.dag
import strom.format

val pipeline = dag("products") {
    val idsChannel = channel<Int>("ids", capacity = 2)

    stage("read") {
        val ids = to(idsChannel)
        work {
            for (id in 1..3) {
                ids.send(id)
            }
        }
    }
    stage("save") {
        val ids = from(idsChannel)
        work {
            for (id in ids) {
                // if (id == 2) {
                //     error("Unknown product $id")
                // }
                delay(10) // Simulate a database write.
            }
        }
    }
}

suspend fun main() {
    println(pipeline.run().format())
}
```

**Successful run.** All three IDs reach `save` and the channel closes normally.

```text
products  COMPLETED  46ms
Execution: 648205b5-359b-4ff6-bf15-2629d563fd61

Stages
  read  COMPLETED  workers=1  received=0  emitted=3
  save  COMPLETED  workers=1  received=3  emitted=0

Channels
  ids  CLOSED  capacity=2  sent=3  received=3
```

**Failed run.** Uncomment the `if` block. `save` receives ID 2 but fails
before writing it. `run()` throws `DagExecutionException`. Its message includes
the final snapshot, so logging the exception shows where the run failed.

```text
Exception in thread "main" strom.DagExecutionException: products  FAILED  27ms
Execution: eef5309f-bae0-4754-bba5-015b60ed3cae

Stages
  read  COMPLETED  workers=1  received=0  emitted=3
  save  FAILED  workers=1  received=2  emitted=0

Channels
  ids  CANCELLED  capacity=2  sent=3  received=2

First failure
  products/save/worker-1  java.lang.IllegalStateException: Unknown product 2
    ...
Caused by: java.lang.IllegalStateException: Unknown product 2
    ...
```

For live snapshots, cancellation and concurrent executions, see the
[execution guide](strom-core/README.md).

## 2. Example: DAG with branching, merging and batching

The `lookup` stage routes items down two paths that merge at the `products` channel.
Cache hits go there directly. For misses, `fetch` retrieves up to three products
per request. After the merge, `process` handles batches of up to four products.

```text
lookup ── hits ──────────────────────────┐
   │                                     ▼
   └─ misses → batch(3) → fetch ───→ products → batch(4) → process
```

```kotlin
import strom.Batch
import strom.dag

fun catalog(
    cache: Map<Int, String>,
    fetch: suspend (List<Int>) -> List<String>,
    process: suspend (List<String>) -> Unit,
) = dag("catalog") {
    val missesChannel = channel<Int>("misses")
    val requestsChannel = channel<List<Int>>("requests")
    val productsChannel = channel<String>("products")
    val batchesChannel = channel<List<String>>("batches")

    stage("lookup") {
        val products = to(productsChannel)
        val misses = to(missesChannel)
        work {
            for (id in 1..7) {
                val name = cache[id]
                if (name == null) {
                    misses.send(id)
                } else {
                    products.send(name)
                }
            }
        }
    }
    stage("batch-misses") {
        Batch(from(missesChannel), to(requestsChannel), size = 3)
    }
    stage("fetch", workers = 2) {
        val requests = from(requestsChannel)
        val products = to(productsChannel)
        work {
            for (ids in requests) {
                for (name in fetch(ids)) {
                    products.send(name)
                }
            }
        }
    }
    stage("batch-products") {
        Batch(from(productsChannel), to(batchesChannel), size = 4)
    }
    stage("process") {
        val batches = from(batchesChannel)
        work {
            for (batch in batches) {
                process(batch)
            }
        }
    }
}

suspend fun main() {
    catalog(
        cache = mapOf(1 to "Apple", 4 to "Pear"),
        fetch = { ids ->
            ids.map {
                "Product $it"
            }
        },
        process = { batch ->
            println(batch)
        },
    ).run()
}
```

With two hits, the fetch workers share two requests of sizes 3 and 2. With
`emptyMap()`, they share three requests of sizes 3, 3 and 1. Both runs process
4 then 3 products. Order can vary. `products` stays open until lookup and both
fetch workers finish, then `Batch` flushes the remainder.

## 3. Example: Reusable stage with Spring Boot

Move the fetch loop into a bean. Inject a `ProductClient` whose `fetch` method
accepts a list of IDs and returns product names. Pass the ports when wiring the stage.

```kotlin
import org.springframework.stereotype.Component
import strom.Input
import strom.Output
import strom.Stage

@Component
class ProductFetcher(private val client: ProductClient) {
    fun downloadProductNames(
        requests: Input<List<Int>>,
        products: Output<String>,
    ) = Stage {
        work {
            for (ids in requests) {
                for (name in client.fetch(ids)) {
                    products.send(name)
                }
            }
        }
    }
}
```

Inject `productFetcher` into the pipeline builder and replace the `fetch` stage:

```kotlin
stage("fetch", workers = 2) {
    productFetcher.downloadProductNames(
        requests = from(requestsChannel),
        products = to(productsChannel),
    )
}
```

Strom calls `downloadProductNames` once during wiring. Each execution initializes
the returned `Stage` and runs `work` once per worker. The singleton client must
support concurrent calls across runs.
Without Spring, construct `ProductFetcher(client)` directly.

## 4. Example: Monitoring concurrent runs with strom-micrometer

The optional `strom-micrometer` module includes `strom-core`. Create one collector
at application startup. Give it your `MeterRegistry` and an application scope
backed by a `SupervisorJob` so a monitoring failure doesn't cancel pipeline runs.

```kotlin
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import strom.Dag
import strom.ExecutionRegistry
import strom.micrometer.StromMetrics
import kotlin.time.Duration.Companion.seconds

class PipelineMonitor(applicationScope: CoroutineScope, meters: MeterRegistry) {
    private val executions = ExecutionRegistry()
    private val metrics = StromMetrics(executions, meters, applicationScope)
    private val reportFailure = CoroutineExceptionHandler { _, failure ->
        System.err.println("Strom sampling stopped: $failure")
    }
    private val sampler = applicationScope.launch(reportFailure) {
        metrics.collectEvery(15.seconds)
    }

    suspend fun runTwice(pipeline: Dag) = coroutineScope {
        repeat(2) {
            launch {
                pipeline.run(executions)
            }
        }
    }

    suspend fun shutdown() {
        metrics.shutdown()
        sampler.join()
    }
}
```

Call `monitor.runTwice(pipeline)` to run the first example twice concurrently.
Handle pipeline failures at the call site. Call `monitor.shutdown()` separately
at application shutdown, after all runs finish and before cancelling the scope.
Shutdown can throw a monitoring error, so don't put it in a run's `finally` block.

`collectEvery` samples live snapshots immediately and every 15 seconds. Both
short runs can finish between samples, so `strom.channel.depth` may never
appear. A separate subscriber records each completion, so after `shutdown()`
the `strom.execution.duration` timer still counts both runs. Shutdown removes
live gauges but keeps counters and timers.

Your registry controls export timing.

## Further reading

- [strom-core](strom-core/README.md): resource ownership, failure handling and diagnosing stalled workers.
- [strom-micrometer](strom-micrometer/README.md): meter names, aggregation and shutdown.
- [strom-monitor](strom-monitor/README.md): open the printed Execution URL to follow the export. The dashboard stays available for three minutes after success to inspect throughput and bottlenecks.
- [Catalog pipeline](example/src/main/kotlin/example/Export.kt) and [runnable example](example/src/main/kotlin/example/Main.kt): run `./gradlew :example:run --args="2 1"` on JDK 17 for two fetch workers and one uploader. Open the printed `/snapshot` URL while the export runs. Look for `catalog/files` at `depth=2/2` with pending sends as the uploader falls behind.
- [Building and releasing](RELEASING.md) · [MIT license](LICENSE)
