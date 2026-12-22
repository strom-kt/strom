# Strom

Strom is a Kotlin coroutine library for orchestrating concurrent, I/O-intensive
workloads. It connects stages with bounded, typed channels to form a directed
acyclic graph (DAG) that runs in the caller's scope without a separate execution engine.

Strom is designed for pipelines that spend most of their time waiting for
databases, HTTP services, message brokers or file storage. It prioritizes
structured concurrency, backpressure, resource ownership and observability
over maximum per-item throughput.

## Design principles

- Stages define their own typed inputs, outputs and business logic.
- Strom orchestrates workers and manages channel lifetimes.
- The application owns coroutine scopes and decides which executions share failures.
- Consumers of a work queue compete for items. Each item goes to one consumer.
- Strom exposes snapshots and completion events. The application decides when to sample, log and alert.
- The core stays independent of application frameworks and monitoring backends.

## Getting started

Use JDK 17 and `./gradlew clean test` to run the tests.

`strom-core` contains the runtime and has no monitoring dependencies. The optional
[strom-micrometer](strom-micrometer/README.md) module includes core transitively
and reports to an application-supplied `MeterRegistry`. `example` uses core alone.

Run `./gradlew build publishAllPublicationsToPreviewRepository` to test the
project and assemble both libraries in `build/preview/io/github/strom-kt/`.
This local Maven repository includes sources, Dokka documentation and POMs.
The default snapshot build needs no credentials. See [Releasing](RELEASING.md)
for signing and Maven Central publication.

## Try a catalog export

Run `./gradlew :example:run` and open the printed `/snapshot` URL while the
export runs. Refresh to see queues fill and drain. Try `./gradlew :example:run
--args='4 1'` for four fetch workers and one uploader. Watch `catalog/files`:
when the queue fills, the partition writer waits for the uploader.

The [pipeline](example/src/main/kotlin/example/Export.kt) reads two generated
ID files, serves cache hits immediately and fetches misses in batches of four.
It writes five products per TSV file. Parse errors and missing IDs go to one
`errors.log` with the input filename and line number. Fetch and upload simulate
latency locally. The demo copies completed files to `example/build/catalog-*/uploads/`
and stops the loopback HTTP server when the run ends. No credentials are needed.

The [export tests](example/src/test/kotlin/example/ExportTest.kt) exercise the
same pipeline with controlled delays, a blocked uploader and a storage failure.

## Define a pipeline

```kotlin
import strom.*

class Square(private val numbers: Input<Int>, private val squares: Output<Int>) : Stage {
    override suspend fun run() {
        for (n in numbers) squares.send(n * n)
    }
}

val squares = dag("squares") {
    val numbers = channel<Int>("numbers", capacity = 16)
    val results = channel<Int>("results", capacity = 8)
    stage("generate") {
        val sequence = to(numbers)
        run { for (n in 1..100) sequence.send(n) }
    }
    stage("square", workers = 4) { Square(numbers = from(numbers), squares = to(results)) }
    stage("print") {
        val values = from(results)
        run { for (result in values) println(result) }
    }
}
```

`stage` registers a named step and returns `Unit`. Each start calls its block
once to wire ports with `from` and `to`. The block returns a `Stage`, either
through inline `run { … }` or a class like `Square`. After graph validation,
each worker calls `run()` on that same instance. Keep worker-local state inside
the worker body and synchronize access to shared mutable state. Output order can change.

Inside `stage`, unqualified `run { … }` builds a stage, even inside the worker
block. Use `kotlin.run { … }` if you want Kotlin's immediate scope function.

Call `squares.run()` to wait for completion, or `val run = squares.start(scope)` to
inspect `run.snapshot()`, request cancellation with `run.cancel()` and wait with
`run.await()`.

## Reuse a component across executions

The [catalog export](example/src/main/kotlin/example/Export.kt) uses a `ProductFetcher`
with a long-lived fetch client. Its `run` method takes the current execution's
channels as named, typed parameters. One batch can produce both products and errors.

```kotlin
class ProductFetcher(private val fetch: suspend (List<Int>) -> Map<Int, String>) {
    fun run(
        batches: Input<List<Request>>,
        products: Output<Product>,
        errors: Output<String>,
    ) = Stage {
        for (batch in batches) {
            val names = fetch(batch.map { it.id })
            for (request in batch) {
                val name = names[request.id]
                if (name == null) errors.send("${request.source} fetch: unknown ID ${request.id}")
                else products.send(Product(request.id, name))
            }
        }
    }
}
```

The pipeline chooses the worker count and connects each parameter to a channel:

```kotlin
stage("fetch", workers = 2) {
    productFetcher.run(
        batches = from(batches),
        products = to(products),
        errors = to(errors),
    )
}
```

`productFetcher.run(...)` creates a fresh `Stage` during wiring. The two workers
start fetching only when Strom calls `Stage.run()`. The component method name
is a convention. You can reuse the component as a Spring singleton if its
dependencies support concurrent calls. Keep execution-specific channels in
the returned `Stage`, never in singleton fields.

## What does Strom own?

Strom validates the graph, starts workers and manages queue lifetimes. Kotlin
propagates failures and cancellation through the caller's coroutine scope.
Stages own their business logic, child coroutines and resources after delivery.
Strom reports execution facts; the application chooses when to sample them,
which failures to retry and how to log or alert.

Inside a graph, `dag("resolve") { ... }` declares a nested DAG in the same
execution. Inside a stage factory, qualify `strom.dag` to define a separate
execution with its own queues and snapshot:

```kotlin
stage("process") {
    val inner = strom.dag("inner") { stage("save") { run { save() } } }
    run { inner.run() }
}
```

The worker still waits for `inner.run()` and propagates its failures. The inner
stages do not appear in the outer snapshot.

## Who receives each item?

Workers compete for items even when they belong to different stages. If CPU
and GPU stages both use `from(requests)`, each request goes to one worker.
Strom guarantees no particular split between them. If both an uploader and an
archiver need every file, send each file to two separate queues instead.

## Who closes the queue?

`from` and `to` register edges during construction. Strom closes each queue
when every worker of every producer has returned successfully. A consumer can
flush a partial batch after its loop. If the last consumer returns with buffered
items or blocked sends, Strom throws `AbandonedQueueException` with the queue's
`queuePath`. Producers can still finish cleanup after the last item is consumed,
but further sends fail.
Drain independent inputs concurrently when sequential reads could block a common producer.

A worker failure stops the execution, including nested DAGs. If a worker's
own `withTimeout` expires while its job is active, Strom reports `FAILED` with
the stage path and original exception. Cancelling the run or its parent instead
reports `CANCELLED`. Start independent executions under `supervisorScope` and handle each `await()` failure
there. Parent cancellation still reaches them all. Send recoverable errors as
ordinary data; fatal cancellation does not guarantee a final drain.

Strom tracks delivery up to the point where a stage takes an item. The stage
owns processing after that. For required parallel work, use `async` and
`awaitAll()` inside `coroutineScope`, as in the merge example. A `launch` child
can time out without failing its parent, even on the last item. Awaiting the
child makes that timeout visible to the worker. Handle optional timeouts inside
the stage, for example with `withTimeoutOrNull` and a fallback.

## Who releases a resource?

Calling `send(item)` transfers ownership to Strom, even if the call throws.
The producer must not release the item in a catch block: a consumer may have
already taken it. The consumer owns the item once `next()` returns, including
inside a `for` loop. Release it in `finally` or transfer it to another queue.

```kotlin
val buffers = channel<Buffer>("buffers", capacity = 16, onUndelivered = pool::release)
```

Strom calls `onUndelivered` for discarded items, including rejected sends,
cancelled pending sends that never reached a consumer, and items reserved by
`hasNext()` but never taken. The callback runs synchronously and may run on
different threads. Keep it fast, thread-safe, non-blocking and non-throwing.
If a callback throws an `Exception`, Strom continues releasing other items and
queues. Inspect
`run.snapshot().cleanupFailures.count` and `.first` for the total and the first
error's channel path, exception type, message and time. Strom does not retry
releases or change the execution outcome. A handled send timeout can therefore
leave cleanup errors even on a successful run. Use `start()` and retain the
handle if you need these diagnostics.

`cleanupFailures.fatal` describes the first JVM `Error` from an undelivered-item
callback. It includes the channel path, type, message and time without changing
the ordinary exception count or `firstFailure`. Strom rethrows the error after
cleanup, even for a cancelled send. If the stage already
failed with a non-cancellation exception, that exception stays primary and
the cleanup error appears in its suppressed exceptions.

For blocking cleanup, such as deleting a temporary workspace, use a `finally`
block around the run and an appropriate dispatcher instead.

## Which worker failed?

Kotlin propagates failures and cancels sibling coroutines. Strom records the
first failure it observes in `run.snapshot().firstFailure`. This can be an
exception that escapes your `Stage.run()` or a graph violation that Strom detects.
Exceptions your stage handles internally never reach Strom.

The snapshot includes the original exception type, message and time. Later
cleanup errors cannot replace that first failure. Successful runs and ordinary
cancellation leave `firstFailure` null.

Worker paths such as `export/resolve/fetch/worker-2` are stable across runs.
Strom prefixes each `CoroutineName` with the execution UUID, so the full name
is `"${run.id}/${failure.path}"`. Workers are numbered from 1. If Strom detects
an abandoned queue after the workers return, `worker` is null and `path` names
the stage. Concurrent failures can race; the first recorded failure is a starting
point for investigation, not a guarantee of chronological order.

## How fast is a run moving?

Take two snapshots of the same execution. Divide the change in a channel's
`received` counter by the elapsed seconds between the two `capturedAt` values.
For example, 120 more messages in 3 seconds means 40 messages per second.
Each batch counts as one message. `capturedAt` is the wall-clock time when
sampling finished. Use a positive interval and compare counters from the same run.

## Where is a run stuck?

`lastSentAt` records the last successful send and `lastReceivedAt` records when
a consumer last took an item. Both start as null. A stage's `lastProgressAt`
tracks the latest of those operations across its ports. A DAG reports the latest
progress of its children. Waiting for a queue or processing a long request does
not advance these timestamps.

`ChannelSnapshot.status` replaces `closed`:

| Status | Meaning |
| --- | --- |
| `OPEN` | Producers can still send. |
| `DRAINING` | Producers finished but consumers still have items to take. |
| `CLOSED` | Producers finished and consumers took all items. |
| `CANCELLED` | The run stopped before the queue closed normally. |

Inspect `run.snapshot().channel("numbers")`. A sustained full `estimatedDepth`
with `pendingSends > 0` suggests downstream backpressure. `outstanding` counts
items from send registration until the consumer calls `next()` or the item is
discarded. It includes blocked sends, so it can exceed capacity. Counts are sampled
independently; pending calls include in-flight operations, and cancelled queues
can discard buffered values. Inspect `root.child("square")` on the snapshot for
timestamps, worker counts and throughput counters. Calling `dag("resolve")`
inside `dag("catalog")` groups its stages under `catalog/resolve` in the same
snapshot tree. The nested DAG runs and fails with its parent.

For a stage with parallel workers, inspect `root.child("square").workerSnapshots`.
Each entry describes one invocation of `Stage.run()`, including its path, status,
start and finish times, transfer counters and `lastProgressAt`. A healthy peer
can keep the stage moving while another worker stalls. Check `pendingOperations`
for the channel path, direction and start time of each in-flight send or read.
Structured child coroutines share their worker, so a merge can show two reads
at once. A read stops waiting when `hasNext()` returns; only `next()` counts as
progress. An empty list says nothing about HTTP calls or other work outside Strom.

## How do I inspect concurrent runs?

Share one optional registry across the executions you want to observe:

```kotlin
import kotlin.time.Duration.Companion.minutes

val registry = ExecutionRegistry(retention = 5.minutes, maxRetainedExecutions = 1000)
val execution = squares.start(scope, registry)
println(registry.runningSnapshots())
execution.await()
println(registry.snapshot(execution.id))
```

`squares.run(registry)` also registers the execution. A live query samples the
runs present when the query starts; they can finish while it samples them.
`ExecutionRegistry()` retains up to 1,000 final snapshots for up to 10 minutes.
Pass `retention = Duration.ZERO` to disable history. `finishedSnapshots()`
returns final snapshots oldest first, up to the time or count limit. Expiration
is lazy on completion or history lookup. `snapshot(id)` checks both sets and
returns null for unknown or expired IDs. Execution handles still work after eviction.

## How do I consume completion events?

Subscribe before starting runs. Each subscription gets a separate bounded channel
(default capacity 1,000) with no replay. After cleanup, Strom offers the same final
snapshot to each subscriber, even with zero retention. `run(registry)` enqueues
failures before propagating them. It never waits for processing or buffer space.
Use an application-owned, supervised scope for readers so a failure in one reader
cannot cancel the others or the DAG. Use a dispatching context, not `Unconfined`.

```kotlin
val alerts = registry.subscribe("alerts", capacity = 100)
val reader = applicationScope.launch {
    try {
        for (snapshot in alerts) {
            snapshot.firstFailure?.let { println("${snapshot.id} failed at ${it.path}: ${it.message}") }
            snapshot.cleanupFailures.fatal?.let { println("${snapshot.id} cleanup failed at ${it.channelPath}: ${it.message}") }
        }
    } catch (failure: SubscriptionOverflowException) {
        println(failure.message)
    } finally {
        alerts.close()
    }
}

// After all executions finish, before cancelling applicationScope:
try {
    alerts.shutdown(reader)
} catch (failure: ConsumerShutdownTimeoutException) {
    println(failure.message)
}
```

Overflow disconnects only the full subscription. Its reader drains accepted events
then sees `SubscriptionOverflowException`. The rejected event and later events
do not enter that queue. Subscribe again to receive future completions.

`close()` stops delivery and leaves buffered events readable. `shutdown(reader)`
also waits up to one second for that reader (override with a positive, finite
`timeout`). Cancelling the caller before or during shutdown still gives the reader
that grace period. Strom finishes cleanup before propagating caller cancellation,
which takes precedence over shutdown errors. On timeout
it requests cancellation and reports the consumer name, timeout and number of
queued events discarded. An event already taken by the reader is excluded; Kotlin
cannot forcibly stop non-cooperative code. A reader that exits early with queued
events also causes shutdown to report the discarded count. Handle reader failures
in the reader's scope: `shutdown` joins the job without rethrowing its failure.

## Executable examples

- [PipelineTest](strom-core/src/test/kotlin/strom/PipelineTest.kt): competing workers, cache hits bypassing batched misses, shared outputs and an error writer.
- [ExecutionTest](strom-core/src/test/kotlin/strom/ExecutionTest.kt): backpressure, concurrent runs, supervision, cancellation, multiple inputs, parallel producers and invalid graphs.
- [OwnershipTest](strom-core/src/test/kotlin/strom/OwnershipTest.kt): undelivered items during cancellation, iterator abandonment and rejected sends.
- [UploadTest](strom-core/src/test/kotlin/strom/UploadTest.kt): real temporary files and a simulated upload service. The uploader deletes files it receives; the application owns cleanup of unconsumed files on cancellation.
