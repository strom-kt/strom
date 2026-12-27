# Strom

[![strom-core on Maven Central](https://img.shields.io/maven-central/v/io.github.strom-kt/strom-core?label=strom-core)](https://central.sonatype.com/artifact/io.github.strom-kt/strom-core)
[![strom-micrometer on Maven Central](https://img.shields.io/maven-central/v/io.github.strom-kt/strom-micrometer?label=strom-micrometer)](https://central.sonatype.com/artifact/io.github.strom-kt/strom-micrometer)
[![strom-monitor on Maven Central](https://img.shields.io/maven-central/v/io.github.strom-kt/strom-monitor?label=strom-monitor)](https://central.sonatype.com/artifact/io.github.strom-kt/strom-monitor)
[![Build](https://github.com/strom-kt/strom/actions/workflows/build.yml/badge.svg)](https://github.com/strom-kt/strom/actions/workflows/build.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/strom-kt/strom/blob/main/LICENSE)

Strom is a Kotlin library for high-throughput data pipelines. It lets you process
large datasets in stages without loading the entire dataset into memory.

Connect stages with typed, bounded channels to form a directed acyclic graph
(DAG). Tune each stage independently by adjusting worker counts and batch sizes.

A **DAG** is a reusable **blueprint** for your pipeline. Each time you start it,
you get a new **execution** in your coroutine scope. You can take **snapshots**
at any time to see how that execution is progressing.

```text
┌─────────────────┐  start(scope)  ┌───────────┐  snapshot()  ┌──────────┐
│ DAG (blueprint) │ ─────────────▶ │ Execution │ ───────────▶ │ Snapshot │
└─────────────────┘                └───────────┘              └──────────┘
```

If you only need the final snapshot, `run()` starts an execution and waits for it to finish.

## Execution guarantees

- `dag()` validates the wiring once. Concurrent executions of the same DAG get their own queues and per-run resources.
- Each delivered item goes to one consumer, even when several workers or stages share a channel.
- A full channel suspends senders until consumers make room. When all producers finish successfully, the channel closes and consumers can drain it.
- An unhandled worker failure cancels the entire run. Cancellation does not guarantee that buffered items will be processed.
- Strom runs registered cleanup callbacks on success, failure and cancellation. It records cleanup failures in the execution snapshot.

See the [core guide](strom-core/README.md) for [wiring checks](strom-core/README.md#what-does-strom-check-before-execution),
[shared state](strom-core/README.md#where-should-mutable-state-live) and [resource cleanup](strom-core/README.md#dag-stage-and-worker-cleanup).

## Installation

Strom requires Java 17 or later. To install it from Maven Central, add this to `build.gradle.kts`:

```kotlin
dependencies {
    implementation("io.github.strom-kt:strom-core:0.5.0")
}
```

For a local dashboard or Micrometer metrics, choose either or both dependencies
below. Each includes `strom-core`, so you can omit the separate core dependency.

```kotlin
dependencies {
    implementation("io.github.strom-kt:strom-monitor:0.5.0")
    implementation("io.github.strom-kt:strom-micrometer:0.5.0")
}
```

## Example 1: Simple DAG with 2 stages and 1 channel

`read` sends three product IDs to `save`, which simulates a database write
for each ID. Both stages share `idsChannel`. Each names its end `ids`: `to(idsChannel)`
for sending and `from(idsChannel)` for receiving. `work` defines what each worker does.

```kotlin
import kotlinx.coroutines.delay
import strom.dag
import strom.format

val productIds = 1..3

val pipeline = dag("products") {
    val idsChannel = channel<Int>("ids", capacity = 2)

    stage("read") {
        val ids = to(idsChannel)
        work {
            for (id in productIds) {
                ids.send(id)
            }
        }
    }
    stage("save") {
        val ids = from(idsChannel)
        work {
            setProgressTotal(productIds.count().toLong())
            for (id in ids) {
                // if (id == 2) error("Unknown product $id")
                delay(10) // Simulate a database write.
                addProgress()
            }
        }
    }
}

suspend fun main() {
    val snapshot = pipeline.run()
    println(snapshot.format())
}
```

**Successful run.** All three IDs reach `save` and the channel closes normally.

```text
products  COMPLETED  46ms
Execution: 648205b5-359b-4ff6-bf15-2629d563fd61

Stages
  read  COMPLETED  workers=1  received=0  emitted=3
  save  COMPLETED  workers=1  received=3  emitted=0  progress=3/3

Channels
  ids  CLOSED  capacity=2  sent=3  received=3
```

**Failed run.** Uncomment the `if` line. `save` receives ID 2 but fails
before writing it, so `received=2` while `progress=1/3`.
`run()` throws `DagExecutionException`. Its message includes
the final snapshot, so logging the exception shows where the run failed.

```text
Exception in thread "main" strom.DagExecutionException: products  FAILED  27ms
Execution: eef5309f-bae0-4754-bba5-015b60ed3cae

Stages
  read  COMPLETED  workers=1  received=0  emitted=3
  save  FAILED  workers=1  received=2  emitted=0  progress=1/3

Channels
  ids  CANCELLED  capacity=2  sent=3  received=2

First failure
  products/save/worker-1  java.lang.IllegalStateException: Unknown product 2
    ...
Caused by: java.lang.IllegalStateException: Unknown product 2
    ...
```

**Live snapshots.** Take snapshots at any time during a run to get insights into
progress, throughput, failures and cleanup activity. `save` calls `setProgressTotal`
once and `addProgress()` after each write. The progress bar reads the completed
count and total from the stage snapshot and shows the average write rate.

To follow 20 IDs, change `1..3` to `1..20` and `delay(10)` to `delay(250)` in
the first example. Replace `main` with this version to sample progress every 250 ms:

```kotlin
suspend fun main() = kotlinx.coroutines.coroutineScope {
    val start = kotlin.time.TimeSource.Monotonic.markNow()
    val execution = pipeline.start(this)
    val width = 20 // Characters, independent of the number of IDs.
    do {
        delay(250)
        val snapshot = execution.snapshot()
        val progress = snapshot.root.child("save").progress ?: continue
        val total = progress.total?.takeIf { it > 0 } ?: continue
        val saved = progress.current
        val filled = (saved.toDouble() / total * width).toInt().coerceAtMost(width)
        val bar = "#".repeat(filled).padEnd(width, '-')
        val rate = saved * 1000.0 / start.elapsedNow().inWholeMilliseconds
        System.out.printf("\rSave [%s] %2d/%d saved | avg %4.1f IDs/s", bar, saved, total, rate)
    } while (!snapshot.isFinal)
    val finalSnapshot = execution.await()
    println()
    println(finalSnapshot.format())
}
```

![The progress bar reaches 20 saved IDs before the final snapshot shows the completed run.](docs/live-snapshots.gif)

See the core guide for [progress without a known total](strom-core/README.md#how-much-work-is-left)
and [cancelling a run](strom-core/README.md#inspect-or-cancel-a-running-execution).

## Example 2: DAG with branching, merging and batching

The `lookup` stage routes items down two paths that merge at the `products` channel.
Cache hits go there directly. For misses, `fetch` retrieves up to three products
per request. After the merge, `process` handles batches of up to four products.

```text
lookup ── hits ──────────────────────────┐
   │                                     ▼
   └─ misses → batch(3) → fetch ───→ products → batch(4) → process
```

```kotlin
import kotlinx.coroutines.delay
import strom.Batch
import strom.dag
import kotlin.time.Duration.Companion.seconds

class ProductClient {
    suspend fun fetch(ids: List<Int>): List<String> {
        delay(50) // Simulate an HTTP request.
        return ids.map { "Product $it" }
    }
}

val client = ProductClient()
val cache = mapOf(1 to "Apple", 4 to "Pear")

val catalog = dag("catalog") {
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
        Batch(from(missesChannel), to(requestsChannel), size = 3, maxWait = 1.seconds)
    }
    stage("fetch", workers = 2) {
        val requests = from(requestsChannel)
        val products = to(productsChannel)
        work {
            for (ids in requests) {
                val names = client.fetch(ids)
                for (name in names) {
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
                println(batch)
            }
        }
    }
}

suspend fun main() {
    catalog.run()
}
```

Two cache hits leave five IDs to fetch, normally in requests of three and two.
If misses arrive slowly, [`maxWait`](strom-core/README.md#how-long-does-a-batch-wait)
flushes a partial request one second after its first ID arrives. Both fetch
workers share the client declared outside the DAG, so it must support concurrent
calls. The `products` channel stays open until `lookup` and both `fetch` workers
finish. `process` prints four products, then the remaining three. Order can vary.

## Further reading

- [Strom Core](strom-core/README.md): inspect a blueprint, manage resources and diagnose stalled workers.
- [Strom Monitor](strom-monitor/README.md#try-the-catalog-export): run the [catalog export](example/src/main/kotlin/example/Export.kt) and watch throughput and backpressure in your browser.
- [Strom Micrometer](strom-micrometer/README.md#monitor-concurrent-runs): export metrics across concurrent runs.
- [Building and releasing](RELEASING.md) · [MIT license](LICENSE)
