# Strom

Strom builds I/O pipelines from Kotlin coroutines. Connect stages with typed,
bounded channels to form a directed acyclic graph (DAG). You choose the worker
counts and buffer sizes. Strom runs the graph in your coroutine scope without
requiring a separate execution engine, application framework or monitoring backend.

Strom is designed for workloads that spend most of their time waiting on
databases, HTTP services, message brokers or file storage. It prioritizes
structured concurrency, backpressure, resource ownership and observability
over maximum per-item throughput.

## Execution guarantees

- Before starting workers, Strom rejects cycles and channels without a producer or consumer.
- Each execution creates fresh channels and calls each stage factory once. Workers of the same stage share the returned instance.
- Workers compete for items. Each delivered item goes to one consumer, even when several stages read from the same channel.
- A full buffer suspends sends until space becomes available. After all producers finish successfully, Strom closes the channel so consumers can drain it.
- An unhandled worker failure cancels the rest of the execution, including nested DAGs. Cancellation does not guarantee a final drain.
- Execution snapshots expose queue depths, pending operations, worker progress and the first failure Strom observed.

## 1. Run two stages and log the final snapshot

`read` sends three IDs to `print`. Use `from` and `to` to wire the channel and
`run` to define what each worker does.

```kotlin
import kotlinx.coroutines.supervisorScope
import strom.*

val pipeline = dag("products") {
    val ids = channel<Int>("ids", capacity = 2)

    stage("read") {
        val requests = to(ids)
        run { for (id in 1..3) requests.send(id) }
    }
    stage("print") {
        val requests = from(ids)
        run {
            for (id in requests) {
                // if (id == 2) error("Unknown product $id")
                println(id)
            }
        }
    }
}

suspend fun main() = supervisorScope {
    val execution = pipeline.start(this)
    try {
        execution.await()
    } finally {
        val snapshot = execution.snapshot()
        println(snapshot)
        snapshot.firstFailure?.let { println("${it.path}: ${it.message}") }
    }
}
```

Uncomment the `error` line to see `products/print/worker-1: Unknown product 2`.
The `finally` block logs the snapshot before the failure propagates. If you
don't need an execution handle, call `pipeline.run()` instead.

## 2. Batch cache misses separately from processing

Cache hits go straight to `products`. Fetch up to three missing IDs per request,
then process up to four products per batch regardless of where they came from.

```text
lookup ── hits ──────────────────────────┐
   │                                     ▼
   └─ misses → batch(3) → fetch ───→ products → batch(4) → process
```

```kotlin
import strom.*

fun catalog(
    cache: Map<Int, String>,
    fetch: suspend (List<Int>) -> List<String>,
    process: suspend (List<String>) -> Unit,
) = dag("catalog") {
    val misses = channel<Int>("misses")
    val requests = channel<List<Int>>("requests")
    val products = channel<String>("products")
    val batches = channel<List<String>>("batches")

    stage("lookup") {
        val hits = to(products)
        val missing = to(misses)
        run {
            for (id in 1..7) {
                val name = cache[id]
                if (name == null) missing.send(id) else hits.send(name)
            }
        }
    }
    stage("batch-misses") { Batch(from(misses), to(requests), size = 3) }
    stage("fetch", workers = 2) {
        val pending = from(requests)
        val names = to(products)
        run { for (ids in pending) for (name in fetch(ids)) names.send(name) }
    }
    stage("batch-products") { Batch(from(products), to(batches), size = 4) }
    stage("process") {
        val ready = from(batches)
        run { for (batch in ready) process(batch) }
    }
}

suspend fun main() {
    catalog(
        cache = mapOf(1 to "Apple", 4 to "Pear"),
        fetch = { ids -> ids.map { "Product $it" } },
        process = { batch -> println(batch) },
    ).run()
}
```

With two hits, the fetch workers share two requests of sizes 3 and 2. With
`emptyMap()`, they share three requests of sizes 3, 3 and 1. Both runs process
4 then 3 products. Order can vary. `products` stays open until lookup and both
fetch workers finish, then `Batch` flushes the remainder.

## 3. Extract a reusable stage with Spring Boot

Move the fetch loop into a bean. Inject a `ProductClient` whose `fetch` method
accepts a list of IDs and returns product names. Pass the channels separately
for each execution.

```kotlin
import org.springframework.stereotype.Component
import strom.*

@Component
class ProductFetcher(private val client: ProductClient) {
    fun run(requests: Input<List<Int>>, products: Output<String>) = Stage {
        for (ids in requests) {
            for (name in client.fetch(ids)) products.send(name)
        }
    }
}
```

Inject `productFetcher` into the pipeline builder and replace the `fetch` stage:

```kotlin
stage("fetch", workers = 2) {
    productFetcher.run(requests = from(requests), products = to(products))
}
```

`productFetcher.run(...)` returns a fresh `Stage` during wiring. Both workers
share it. The singleton client must support concurrent calls across runs.
Without Spring, construct `ProductFetcher(client)` directly.

## 4. Monitor concurrent runs with strom-micrometer

The optional `strom-micrometer` module includes `strom-core`. Run the first
pipeline twice with one collector and your application's `MeterRegistry`:

```kotlin
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.*
import kotlin.time.Duration.Companion.seconds
import strom.*
import strom.micrometer.StromMetrics

suspend fun monitor(pipeline: Dag, meters: MeterRegistry) = supervisorScope {
    val executions = ExecutionRegistry()
    val metrics = StromMetrics(executions, meters, this)
    val sampler = launch { metrics.collectEvery(15.seconds) }
    try {
        coroutineScope {
            repeat(2) { launch { pipeline.run(executions) } }
        }
    } finally {
        metrics.shutdown()
        sampler.join()
    }
}
```

`collectEvery` samples live snapshots immediately and every 15 seconds to
update gauges such as `strom.channel.depth`. A separate subscriber records
`strom.execution.duration` and any remaining counter changes on completion,
so even if both runs finish before the next sample, the timer counts both.
Your registry controls export timing. In a service, keep the collector alive
across requests and call `shutdown()` once after the last run.

## Further reading

- [strom-core](strom-core/README.md): resource ownership, failure handling and diagnosing stalled workers.
- [strom-micrometer](strom-micrometer/README.md): meter names, aggregation and shutdown.
- [Runnable catalog export](example/src/main/kotlin/example/Export.kt): run `./gradlew :example:run` on JDK 17 and open the printed `/snapshot` URL.
- [Building and releasing](RELEASING.md) · [MIT license](LICENSE)
