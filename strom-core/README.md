# Strom core

This guide covers [Strom](../README.md) blueprints, resources and execution
snapshots. For aggregated metrics, see [strom-micrometer](../strom-micrometer/README.md).

## Define a pipeline

Four `fetch` workers share a stream of product IDs. While one worker waits for
an HTTP response, the others can fetch different products. Here `delay` simulates
the wait so you can run the example offline.

```kotlin
import kotlinx.coroutines.delay
import strom.dag
import strom.format

class ProductClient {
    suspend fun fetchName(id: Int): String {
        delay(50)
        return "Product $id"
    }
}

val productClient = ProductClient()

val products = dag("products") {
    val idsChannel = channel<Int>("ids", capacity = 16)
    val namesChannel = channel<String>("names", capacity = 8)
    stage("read") {
        val ids = to(idsChannel)
        work {
            for (id in 1..100) {
                ids.send(id)
            }
        }
    }
    stage("fetch", workers = 4) {
        val ids = from(idsChannel)
        val names = to(namesChannel)
        work {
            for (id in ids) {
                val name = productClient.fetchName(id)
                names.send(name)
            }
        }
    }
    stage("print") {
        val names = from(namesChannel)
        work {
            for (name in names) {
                println(name)
            }
        }
    }
}

suspend fun main() {
    println(products.format())
    println(products.run().format())
}
```

`dag()` wires and validates the graph synchronously before returning a `Dag`.
`products.format()` shows its immutable topology without running it.

```text
dag products
  stage read (workers=1)
  stage fetch (workers=4)
  stage print (workers=1)
products/read → products/ids (capacity=16) → products/fetch
products/fetch → products/names (capacity=8) → products/print
```

`println(products.toMermaid())` prints a Mermaid flowchart. Paste it
inside a `mermaid` code block on GitHub. Rectangles show stages and worker counts,
rounded nodes show channels and capacities, and groups show nested DAGs.
No monitor or JavaScript dependency is needed to generate the source.

For programmatic inspection, `products.topology.root` contains the stage tree and
`products.topology.channels` lists routes by full path. Each `dag()` declaration
gets its own `products.id`, even for identical names and wiring. Each run gets a
fresh `snapshot.id` and shares the blueprint's `snapshot.topology`.

`products.run().format()` shows the final snapshot of one execution.

Each `stage` block runs once during wiring. Connect ports with `from` and `to`,
then define `work` as the last expression. Each execution reuses the ports and
stage definitions. Each worker runs `work` independently, so names may arrive
in a different order than the IDs.

All four workers and all runs share the same `productClient`. The example client
is stateless. If you substitute a real HTTP client, make sure it supports
concurrent requests.

`channel<Int>("ids")` declares a `Connection<Int>` backed by a fresh queue
for each execution. A stage accesses the queue through a port: `from(idsChannel)`
returns an `Input<Int>` and `to(idsChannel)` returns an `Output<Int>`. The queue holds
64 items by default. With `capacity = 0`, each send waits for a receiver
instead of buffering an item (a rendezvous). An explicit [pause](#pause-a-running-execution)
temporarily relaxes both limits.

**Send or receive only in `work`.** Helpers and child coroutines running under that worker
can use its ports. Strom checks port access at runtime and rejects sends and
receives during initialization, cleanup or another stage's work. Keep each
iterator local to the worker that reads it.

## Where should mutable state live?

Ordinary variables declared in `dag` or lowercase `stage` are shared across
runs, including concurrent ones. Create state where you need it and synchronize
access when workers can mutate it concurrently.

| Who needs it? | Where to create it | Example |
|---|---|---|
| One worker | Inside `work { … }`, before the loop | A reusable buffer |
| All workers of one stage in one run | In a `resource` in that stage | A thread-safe set of IDs already processed |
| Several stages in one run | In a [resource](#dag-stage-and-worker-cleanup) in their common DAG | A thread-safe client |
| Multiple runs | During wiring or outside `dag` | An application-managed database pool |

For example, put a deduplication set in a stage resource so all workers agree on which
IDs they've seen and each run starts empty. Inside `work`, two workers could
process the same ID. Directly in `stage`, a later run could skip IDs from an earlier one.

## What does Strom check before execution?

If a `stage`, `channel` or nested `dag` declaration throws, no stage initializes
and no worker starts. Uncaught exceptions propagate unchanged. If you catch the
exception and finish wiring, Strom throws `IllegalStateException` with the first
failed declaration's path and original cause. In either case, `dag()` fails
without returning a runnable graph.

For optional stages, resolve the configuration before declaring the stage and
skip the declaration if needed. You can also recover from a configuration error
inside a factory as long as the declaration completes successfully. Strom cannot
undo side effects of your wiring code.

`dag()` checks the wiring once. Neither `run()` nor `start(scope)` repeats it:

- Every channel needs at least one producer and one consumer. Several stages can
  share a channel, but each stage can declare `from` or `to` only once per
  direction for that channel. Reuse the port if you need it in multiple places.
- Setting `cleanupWorkers` above one requires an `onUndelivered` callback.
- A stage factory can return a reusable `Stage` or the result of one inline
  `work` call. Strom rejects a second `work` call or a discarded `work` result.
  Conditional branches are fine: only the branch that runs counts.
- A cycle error lists the stages and channels in the loop, for example
  `Cycle detected: stage:export/fetch → channel:export/retry → stage:export/fetch`.

Inside `Stage { … }`, Strom checks the same `work` rule during initialization,
before that stage's workers start. If the check fails, registered cleanup still
runs. To run one body in parallel, set `workers` on `stage`.

## How does Strom handle coroutine scopes?

`products.run()` creates a child scope with Kotlin's `coroutineScope` and waits
for the final `ExecutionSnapshot`.
Cancelling the caller cancels the execution. An unhandled worker failure cancels
the other workers, including those in nested DAGs.

### Choose a dispatcher

By default, `run()` uses the caller's dispatcher and `start(scope)` uses the
scope's dispatcher. Nested DAGs and stages inherit their parent's dispatcher.
Set `dispatcher` where the workload changes. For example, compute scores on
`Dispatchers.Default` and move only the blocking database writes to `Dispatchers.IO`:

```kotlin
import kotlinx.coroutines.Dispatchers
import strom.dag

val export = dag("export", dispatcher = Dispatchers.Default) {
    val scoresChannel = channel<Int>("scores")
    stage("score") {
        val scores = to(scoresChannel)
        work {
            for (product in products) {
                val score = computeScore(product)
                scores.send(score)
            }
        }
    }
    stage("save", workers = 2, dispatcher = Dispatchers.IO) {
        val scores = from(scoresChannel)
        work {
            for (score in scores) {
                database.save(score)
            }
        }
    }
}
```

`workers = 2` allows two writes at once. The dispatcher determines where those
workers run. A nonblocking suspending client usually needs no switch. For a
single blocking call in otherwise CPU-bound work, use Kotlin's
`withContext(Dispatchers.IO)` around just that call.

`dag()` always wires and validates on the calling thread. Each DAG or stage
initializes and cleans up its resources on its own effective dispatcher. The
stage dispatcher also covers `Stage` initialization, `work` and worker cleanup.
`onUndelivered` uses the dispatcher of the DAG that declared the channel.

### Inspect or cancel a running execution

If you only need the final snapshot, **prefer `products.run()`** and catch
`DagExecutionException` around that call. Use `products.run(registry)` the
same way when you want to monitor the run.

`products.start(scope)` returns a handle. The supplied `CoroutineScope` owns
the execution. Cancelling the scope cancels all its children, while
`execution.cancel()` cancels just that execution.

When you need a handle, **catch the failure outside the owning `coroutineScope`**:

```kotlin
import kotlinx.coroutines.coroutineScope
import strom.DagExecutionException
import strom.format

try {
    coroutineScope {
        val execution = products.start(this)
        println(execution.snapshot().format())
        execution.await()
    }
} catch (failure: DagExecutionException) {
    println(failure.snapshot.format())
    throw failure
}
```

`await()` returns the final snapshot on success. It is also cancellable. A
failed child can cancel the coroutine waiting inside the same scope before
`await()` resumes. In that case, `await()` throws `CancellationException`,
but the enclosing `coroutineScope` propagates the original `DagExecutionException`.
The same catch placement works with `products.start(this, registry)`.

### Pause a running execution

`withPaused` (available in 0.7.0 development builds) waits for workers to reach
safe boundaries or finish, including pending cleanup. Call it from outside the
execution. It returns `false` without running the block if the run finishes first.

```kotlin
val execution = products.start(this)
execution.withPaused {
    println(execution.snapshot().format())
}
execution.await()
```

`from(channel)` parks a worker before its next receive. A worker already processing
an item can finish it. **Sends never pause the worker.** Sources and long loops
should call `pauseIfRequested()` regularly, after updating their state:

```kotlin
work {
    for (id in 1..100) {
        ids.send(id)
        addProgress()
        pauseIfRequested()
    }
}
```

While workers reach these boundaries, even full or rendezvous channels accept
additional messages in memory. Size the work between boundaries accordingly.
After resume, new sends wait for the backlog to drain below the configured
capacity. Repeated pauses can add to a backlog that hasn't drained yet.

Use `from(channel, pausable = false)` when a group of reads must finish together,
then call `pauseIfRequested()` yourself. A read from an empty nonpausable input
can wait indefinitely if its producer has parked. The default has no timeout;
wrap `withPaused` in `withTimeout` or `withTimeoutOrNull` to bound it.

Pause directly in `work`, outside nested coroutine scopes and after joining
children. Consume any item reserved by `hasNext()` with `next()` first. Strom
rejects unsafe pauses and overlapping requests with `IllegalStateException`.
`Batch` coordinates its own timed reads. A deadline can expire while paused,
but the batch won't flush until work resumes.

Strom releases the pause even if the caller times out or the block throws.
Normal coroutine cancellation still applies. Don't wait for the execution to
finish inside its pause block. **This is an in-memory pause only.** Workers
continue where they stopped. No coroutine, local state or messages are saved
to disk, and this API does not provide crash recovery.

### Run independent executions

Use `supervisorScope` to handle failures directly around `await()` without
cancelling the caller or sibling executions:

```kotlin
import kotlinx.coroutines.supervisorScope
import strom.DagExecutionException
import strom.format

supervisorScope {
    val first = products.start(this)
    val second = products.start(this)
    for (execution in listOf(first, second)) {
        try {
            execution.await()
        } catch (failure: DagExecutionException) {
            println(failure.snapshot.format())
        }
    }
}
```

Supervision isolates executions from each other. Workers within each DAG still
fail together, and cancelling the parent still cancels both executions.

## Reuse a component across executions

The [catalog export](../example/src/main/kotlin/example/Export.kt) uses a `ProductFetcher`
with a long-lived fetch client. Its `downloadProductNames` method takes typed
ports during wiring. One batch can produce both products and errors.

```kotlin
import strom.Input
import strom.Output
import strom.Stage

class ProductFetcher(private val fetch: suspend (List<Int>) -> Map<Int, String>) {
    fun downloadProductNames(
        batches: Input<List<Request>>,
        products: Output<Product>,
        errors: Output<String>,
    ) = Stage {
        work {
            for (batch in batches) {
                val names = fetch(batch.map(Request::id))
                for (request in batch) {
                    val name = names[request.id]
                    if (name == null) {
                        val error = "${request.source} fetch: unknown ID ${request.id}"
                        errors.send(error)
                    } else {
                        val product = Product(request.id, name)
                        products.send(product)
                    }
                }
            }
        }
    }
}
```

The pipeline chooses the worker count and connects each parameter to a channel:

```kotlin
stage("fetch", workers = 2) {
    productFetcher.downloadProductNames(
        batches = from(batchesChannel),
        products = to(productsChannel),
        errors = to(errorsChannel),
    )
}
```

`downloadProductNames` runs once, not once per execution. The two workers start
fetching only when they enter `work`. The client must support concurrent calls
from workers and overlapping runs.

## DAG, stage and worker cleanup

Declare `resource` in `dag` to share a value across stages, or in lowercase
`stage` to share it only among that stage's workers. Each execution initializes
resources eagerly in registration order on the owner's dispatcher. A DAG does
this before starting its stages and nested DAGs; a stage does it before `Stage`
initialization and its workers. Read `client.value` in `work`, in `Stage`
initialization or in another resource initializer after the client is ready.

Register `onCleanup` inside the resource initializer, `Stage` or `work`, not
directly in the wiring blocks. Cancellation travels down the
execution tree. Cleanup travels back up: each worker waits for its attached child
coroutines, each stage waits for its workers and initialization children, and each
DAG waits for its stages and nested DAGs. When a failure reaches Strom's worker
or stage scope, Strom signals cancellation to siblings before running that
scope's `onCleanup` callbacks. Siblings can clean up concurrently;
avoid making one sibling's cleanup depend on another's. Release shared resources
in their common DAG instead.

An attached child runs under the current stage or worker's coroutine job.
`StageScope` and `WorkerScope` provide lifecycle callbacks, but neither is a
Kotlin `CoroutineScope`. A bare `launch` can use an outer caller's scope and
outlive the worker. If both refreshes are required, start them inside
`coroutineScope` and await both results:

```kotlin
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope

work {
    coroutineScope {
        val products = async {
            refreshProducts()
        }
        val prices = async {
            refreshPrices()
        }
        awaitAll(products, prices)
    }
}
```

An uncaught timeout in a `launch` child can leave its parent running as if the
refresh succeeded. `awaitAll` propagates that timeout to the worker. If either
refresh fails or times out, `coroutineScope` cancels any remaining work and
waits for both children, including their `finally` blocks, before rethrowing.
Other stages can still process and commit work during that time.

If a child must keep running
after the `work` body returns, launch it with `CoroutineScope(currentCoroutineContext()).launch`
so the worker still waits for it before releasing resources.

The tree follows nesting, not channel direction. If two stages share a client,
close it in their nearest common DAG. Here `resolve` closes its client after
both stages finish, even if other parts of `export` are still running:

```kotlin
import strom.dag

val pipeline = dag("export") {
    dag("resolve") {
        val client = resource {
            val client = createClient()
            onCleanup {
                client.close()
            }
            client
        }
        stage("products") {
            work {
                refreshProducts(client.value)
            }
        }
        stage("prices") {
            work {
                refreshPrices(client.value)
            }
        }
    }
}
```

If only one stage needs a resource, declare it there. Here the application's
`createDataSource()` opens a closeable JDBC connection pool for each run.
Four workers share the pool, but each borrows its own connection. Use
`Dispatchers.IO` because JDBC calls block.

```kotlin
import kotlinx.coroutines.Dispatchers

stage("save", workers = 4, dispatcher = Dispatchers.IO) {
    val products = from(productsChannel)
    val dataSource = resource {
        val source = createDataSource()
        onCleanup {
            source.close()
        }
        source
    }
    work {
        val connection = dataSource.value.connection
        onCleanup {
            connection.close()
        }
        for (product in products) {
            saveProduct(connection, product)
        }
    }
}
```

Register cleanup immediately after acquisition. Each worker returns its connection
when it exits. The stage closes the pool once all its workers finish cleanup.
If initialization fails, Strom still runs the callbacks registered so far.
Use a separate `resource` for each independent value. A single initializer can
also register multiple callbacks. In a reusable `Stage`, you can initialize
shared state directly before `work`.

If only opening and closing a client block, you can switch dispatchers just
for those calls. **Register cleanup before
leaving `withContext`**. Cancellation can prevent the caller from receiving
the newly opened client. The callback runs on the stage dispatcher, so switch
again if closing also blocks:

```kotlin
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

val client = resource {
    withContext(Dispatchers.IO) {
        val opened = createClient()
        onCleanup {
            withContext(Dispatchers.IO) {
                opened.close()
            }
        }
        opened
    }
}
```

If you send [pooled buffers](#who-releases-a-resource) downstream, keep the pool
open until all consumers and `onUndelivered` callbacks finish. On cancellation, each DAG discards its
remaining queued items before running its own cleanup. Only stages in the
declaring DAG or its descendants can use `from` or `to` with that channel.
Strom rejects other connections before workers start. To connect sibling DAGs,
declare the channel in their common ancestor and close its pool there.
`onUndelivered` can read `pool.value` if the pool belongs to that DAG or an ancestor.

Within each scope, `onCleanup` callbacks run in reverse registration order on
success, failure and cancellation. `onCleanup`, `Batch.onDiscard` and
`onUndelivered` can suspend. Strom runs them under `NonCancellable` and waits
for them before publishing the final snapshot.

Keep cleanup self-contained. Release resources or write a log entry. Strom
rejects pipeline channel operations during cleanup. You're responsible for
avoiding concurrent work, starting new pipelines or waiting for other stages
in cleanup. A callback that never returns can prevent the run from finishing.

You control how long cleanup takes. Use `withTimeout` for suspending operations
and `withContext(Dispatchers.IO)` for blocking calls such as deleting a temporary
file. A coroutine timeout alone can't interrupt arbitrary blocking code.
See [cleanup diagnostics](#who-releases-a-resource) for how Strom reports failures.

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
    val inner = strom.dag("inner") {
        stage("save") {
            work {
                save()
            }
        }
    }
    work {
        inner.run()
    }
}
```

The worker still waits for `inner.run()` and propagates its failures. The inner
stages do not appear in the outer snapshot.

## Who receives each item?

Workers compete for items even when they belong to different stages. If CPU
and GPU stages both use `from(requestsChannel)`, each request goes to one worker.
Strom guarantees no particular split between them. If both an uploader and an
archiver need every file, send each file to two separate queues instead.

## How long does a batch wait?

By default, `Batch` sends a batch when it reaches `size` or its input closes
normally. For sparse inputs such as cache misses, you may want to send a
partial batch even while the input stays open.

Set `maxWait` to limit how long a worker waits for more items:

```kotlin
import kotlin.time.Duration.Companion.seconds
import strom.Batch

// Inside dag { ... }
stage("batch") {
    Batch(from(missesChannel), to(requestsChannel), size = 100, maxWait = 5.seconds)
}
```

Each worker starts its own timer when it takes the first item of a batch.
An item arriving four seconds later joins that batch without restarting the
timer. At five seconds the worker starts sending, even if it has only those
two items. A full output channel can still delay delivery. Idle workers send
no empty batches. `maxWait` must be positive. Omit it or pass `Duration.INFINITE`
to disable the timer. The [ownership rules](#who-releases-a-resource) are the
same for timed and full batches.

## How do I merge inputs safely?

If both producers emit the same type, they can send to one channel, as `lookup`
and `fetch` do in the [catalog example](../README.md#example-2-dag-with-branching-merging-and-batching).
The consumer reads one stream until both producers finish.

With **two separate inputs**, reading one to exhaustion before starting the other
can deadlock even in an acyclic graph. Suppose `lookup` sends to both `hits` and
`misses`. If `merge` waits for `hits` to close while `misses` is full, `lookup`
cannot finish its next send, so it cannot close `hits`.

Drain both inputs concurrently. For example, to merge two channels of product IDs
into `idsChannel`, use `async`, `awaitAll` and `coroutineScope` from `kotlinx.coroutines`:

```kotlin
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope

stage("merge") {
    val inputs = listOf(from(hitsChannel), from(missesChannel))
    val ids = to(idsChannel)
    work {
        coroutineScope {
            inputs.map { input ->
                async {
                    for (id in input) {
                        ids.send(id)
                    }
                }
            }.awaitAll()
        }
    }
}
```

Each child reads one input. The worker waits for both children, and the output
can interleave IDs from either input.

## Who closes the queue?

`from` and `to` register edges during construction. Strom closes each queue
after every producer stage finishes successfully, including its cleanup. Never
wait inside producer cleanup for a consumer to reach the end of that queue:
each would be waiting for the other. A consumer can flush a partial batch after
its loop. If the last consumer returns with buffered
items or blocked sends, the execution fails with `AbandonedChannelException` as
the cause. Its `path` identifies the channel. Producers can still finish
cleanup after the last item is consumed, but further sends fail.

A worker failure stops the execution, including nested DAGs. If a timeout escapes
stage initialization or `work` while the enclosing job is active, Strom signals
cancellation to siblings before waiting for attached children to finish cleanup.
It reports `FAILED` with the stage path and original exception. Cancelling the run or its parent instead
reports `CANCELLED`. Send recoverable errors as ordinary data.

Strom checks the calling coroutine for cancellation at the start of each
`send()` and `hasNext()` (including each iteration of a `for` loop), even when
the channel has room or an item is ready. Cancellation can still race with a
transfer already in progress. It doesn't interrupt a blocking call or roll back
a write. For long CPU-bound loops within one item, call
`currentCoroutineContext().ensureActive()` periodically.

Strom tracks delivery up to the point where a stage takes an item. The stage
owns processing after that. For required parallel work, use `async` and
`awaitAll()` inside `coroutineScope`, as in the [merge example](#how-do-i-merge-inputs-safely). A `launch` child
can time out without failing its parent, even on the last item. Awaiting the
child makes that timeout visible to the worker. Handle optional timeouts inside
the stage, for example with `withTimeoutOrNull` and a fallback.

## Who releases a resource?

Calling `send(item)` from the port's worker transfers ownership to Strom, even
if delivery fails. Strom rejects calls outside that worker before taking ownership.
The producer must not release the item in a catch block: a consumer may have
already taken it. The consumer owns the item once `next()` returns, including
inside a `for` loop. Release it in `finally` or transfer it to another queue.

In the following examples, `pool` is a thread-safe buffer pool that the application
creates outside `dag` and keeps open until all runs finish. `pool.release(buffer)`
returns a borrowed buffer for reuse. If release can suspend, use `NonCancellable`
so cancellation doesn't interrupt it at its first suspension point:

```kotlin
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext

// Inside work, when this worker is the last owner of each buffer
for (buffer in buffers) {
    try {
        process(buffer)
    } finally {
        withContext(NonCancellable) {
            pool.release(buffer)
        }
    }
}
```

This `finally` runs as part of the worker. Exceptions from it follow Kotlin's
normal exception rules and don't appear in `cleanupFailures`. Release each
item promptly: registering `onCleanup` per item would retain it until the
worker exits.

`Batch` flushes partial batches when input closes normally. On failure or cancellation,
its worker cleanup calls `onDiscard` for each item still in its buffer. Once a send
starts, the output channel owns the entire batch. For pooled buffers, cover all
three places where an item can be discarded:

```kotlin
import strom.Batch

val buffersChannel = channel<Buffer>("buffers", capacity = 16) { buffer ->
    pool.release(buffer)
}
val batchesChannel = channel<List<Buffer>>("batches") { batch ->
    for (buffer in batch) {
        attempt {
            pool.release(buffer)
        }
    }
}
stage("batch") {
    Batch(from(buffersChannel), to(batchesChannel), size = 8, onDiscard = pool::release)
}
```

`pool::release` refers to the actual pool at declaration time. `Batch.onDiscard`
doesn't provide a scope for reading a per-run `Resource` through `.value`.

Once the consumer takes a batch, it owns **every buffer in that batch**. If
processing the first buffer fails, the other seven still need to go back to
the pool. Put `finally` around the whole batch. Here the application logs each
release exception and continues so one failed release doesn't skip the rest:

```kotlin
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext

stage("process") {
    val batches = from(batchesChannel)
    work {
        for (batch in batches) {
            try {
                for (buffer in batch) {
                    process(buffer)
                }
            } finally {
                withContext(NonCancellable) {
                    for (buffer in batch) {
                        try {
                            pool.release(buffer)
                        } catch (failure: Exception) {
                            failure.printStackTrace()
                        }
                    }
                }
            }
        }
    }
}
```

**Avoid holding scarce resources across stages.** Acquiring a resource upstream
and releasing it downstream introduces an implicit feedback loop that can cause
deadlocks, even when the pipeline itself is acyclic. In this example, if partial
batches hold every buffer in the pool, the producer can't borrow another buffer
and the consumer has no complete batch to release.

Strom calls `onUndelivered` for discarded items, including rejected sends,
cancelled pending sends that never reached a consumer, and items reserved by
`hasNext()` but never taken. A full channel suspends the sender without
discarding anything.

By default, one cleanup worker per channel with an `onUndelivered` callback
releases items one at a time. To overlap independent I/O operations, set
`cleanupWorkers` and make sure the callback is safe to run concurrently:

```kotlin
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.nio.file.Files
import java.nio.file.Path

// Inside the DAG
val filesChannel = channel<Path>("files", capacity = 100, cleanupWorkers = 4) { file ->
    withContext(Dispatchers.IO) {
        Files.deleteIfExists(file)
    }
}
```

Cleanup can overlap processing. A failed `send` can return before the callback
finishes. The owning DAG waits for all releases before cleaning up its
resources, even on cancellation.

**Repeatedly cancelling sends or receives can build a cleanup backlog.**
Even after a successful send, Kotlin can discard the item if the receiver is
cancelled before it resumes. Channel capacity doesn't limit Strom's cleanup
queue. If items are discarded faster than cleanup workers can release them,
the backlog can exhaust memory.
Prefer timing out external calls or the whole run when every item matters.

If a cleanup callback throws, Strom records the failure and runs the remaining
callbacks. Ordinary exceptions, including timeouts, don't change the run's
outcome. Strom can't detect a failure you catch and ignore or one reported
only by a return value. For example, `File.delete()` returns `false` on failure.
Use `Files.deleteIfExists()` if a missing file is fine but other I/O failures
should appear in the snapshot.

Strom can't resume a callback at the line after a throw. If `onCleanup` or
`onUndelivered` releases several resources, wrap each independent release in
`attempt { … }`. It runs the block once, records any thrown failure and returns
so the next release can run. `Batch` already does this for each `onDiscard`.

Check `snapshot.cleanupFailures` even on successful runs. `count` includes all
ordinary exceptions. `entries` holds the first ten in recording order across
the execution, with the channel, worker, stage or DAG path, exception type,
message (up to 1,024 characters) and time. `first` returns the first entry or
`null`. `omitted` counts the rest. `snapshot.format()` shows the retained
entries and how many were omitted.

Execution and cleanup failures both use `Failure`. The snapshot formatter
includes types on cleanup paths so you can distinguish `dag:export/stage:fetch`
from `dag:export/channel:fetch`.

Workers and stages finish only after their cleanup callbacks return. If a
sibling fails during cleanup, a worker or stage can show `CANCELLED` even
after its work returned successfully. If its own `onCleanup` throws a JVM
`Error`, the owner and its ancestors show `FAILED`.

`cleanupFailures.fatal` describes the first JVM `Error` from a cleanup
callback. It includes the path, type, message and time without changing
the ordinary exception count or `firstFailure`. An `Error` in `onCleanup` cancels
the remaining work. An `Error` in `onUndelivered` is deferred until the run ends.
The first failure to trigger cancellation stays primary. If `onCleanup` triggers
cancellation, Strom rethrows that `Error` after cleanup and suppresses independent
failures from siblings shutting down. If a worker failed first, its exception
stays primary. Strom retains up to ten cleanup `Error` objects for propagation,
prioritizing errors from `onCleanup` over deferred channel errors. It skips
suppression if attaching an error would create a cycle.

## How do I read a path?

Topology, snapshots and failures use `StromPath`. Its immutable `segments`
run from the root DAG to the owner. Each segment has a `type` (`DAG`, `STAGE`,
`CHANNEL` or `WORKER`) and a `name`. A worker's name is its one-based number.
Only the root has a null `parent`.

```kotlin
import strom.NodeType

snapshot.firstFailure?.path?.let { path ->
    println(path.format())                     // export/catalog/fetch/worker-2
    println(path.format(includeTypes = true))  // dag:export/dag:catalog/stage:fetch/worker:2
    if (path.last.type == NodeType.WORKER) {
        println(path.parent)                   // export/catalog/fetch
    }
}
```

`toString()` uses the plain format. Compare paths directly: a stage and a
channel with the same name print alike but have different types. Paths identify
locations, not executions. Lookups such as `snapshot.channel("catalog/products")`
and `snapshot.root.child("catalog")` still take names relative to their owner.

## Which worker failed?

For an ordinary execution failure, catch `DagExecutionException` around `run()`
or the [scope that owns the execution](#inspect-or-cancel-a-running-execution).
Its `snapshot` captures the graph after cleanup, its message is `snapshot.format()`,
and its `cause` preserves the original exception. A timeout in an active worker
has a `NodeExecutionException` as the cause, with the timeout underneath it.
Its `path` names the owning stage or DAG. The snapshot's `firstFailure.path`
also identifies the worker when the failure occurred in `work`.
Graph construction and validation errors, ordinary cancellation and JVM `Error`s
propagate without this wrapper.

Check `cause` for a specific failure such as `AbandonedChannelException`. When a worker calls
`inner.run()` and lets its failure propagate, both snapshots report the original
exception type and message, including timeouts. Each names its own worker:
the inner snapshot identifies where the failure started, and the outer snapshot
identifies the caller. The inner `DagExecutionException` retains its snapshot in
the cause chain.

`snapshot.firstFailure` describes the first recorded execution failure, including
initialization errors and queue violations. It can differ from the exception
that triggered cancellation. For example, if a fatal cleanup error cancels a
sibling and that sibling fails during shutdown, `firstFailure` describes the
sibling's failure. `cleanupFailures.fatal` may describe an earlier deferred
channel error. Check the thrown exception to identify the primary failure.

Inspect `DagExecutionException.cause?.suppressed` for independent failures, or
`suppressed` on the error itself when the primary failure is a JVM `Error`.
For example, if a worker times out and an attached child's rollback fails in
`finally`, the timeout stays primary and the rollback failure is suppressed.
Exceptions your stage handles internally never reach Strom.

Throw a fresh exception for each failure. Strom attaches suppressed failures
to the original exception. Reusing the same instance across executions can
mix failures from different runs.

The snapshot stores the exception type, time and first 1,024 characters of the
message. For the full message, inspect the original exception in the cause chain.
If reading the message throws, Strom records `null` for the message. Later
cleanup errors cannot replace that first failure. Successful runs and ordinary
cancellation leave `firstFailure` null.

Worker paths such as `export/resolve/fetch/worker-2` are stable across runs.
Strom prefixes each `CoroutineName` with the execution UUID, so the full name
is `"${execution.id}/${failure.path}"`. Workers are numbered from 1. If initialization fails,
`path` ends at the DAG or stage that was initializing. An abandoned queue
detected after workers return also names the stage. Concurrent failures can race; the first recorded failure is a starting
point for investigation, not a guarantee of chronological order.

## How much work is left?

Call `addProgress()` to count completed files, rows or other units of work.
All workers of a stage share one counter per execution. You can start counting
without knowing the total. For example, `addProgress(page.size.toLong())`
counts the rows in a page even if the source never reports a page count.

If you know the total, call `setProgressTotal` to show a percentage in Strom
Monitor. Here ten workers count files rather than the rows they emit:

```kotlin
import java.util.concurrent.ConcurrentLinkedQueue
import strom.Stage

// Inside dag { ... }
stage("read", workers = 10) {
    val rows = to(rowsChannel)
    Stage {
        val files = ConcurrentLinkedQueue(inputFiles)
        setProgressTotal(files.size.toLong())
        work {
            while (true) {
                val file = files.poll() ?: break
                for (row in readRows(file)) rows.send(row)
                addProgress() // One file, regardless of how many rows it contained.
            }
        }
    }
}
```

Both functions are available in `Stage` and `work`. Setting or revising the
total never resets the count. Totals and increments must be nonnegative, but
the count can exceed an estimate.

`snapshot.root.child("read").progress` is `null` until the first report of
each run. Without a total, two increments give `Progress(current=2, total=null)`
and `snapshot.format()` shows `progress=2`. Calling `setProgressTotal(10)`
changes the display to `progress=2/10`. The [Monitor](../strom-monitor/README.md#inspect-stage-progress)
shows 20% for `read`, even if downstream stages still have work to do.
The final snapshot keeps the last reported values on success, failure or
cancellation. Reporting progress doesn't change `lastProgressAt`, which tracks
channel transfers.

## How fast is a run moving?

Take two snapshots of the same execution. Divide the change in a channel's
`received` counter by the elapsed seconds between the two `capturedAt` values.
For example, 120 more messages in 3 seconds means 40 messages per second.
Each batch counts as one message. `capturedAt` is the wall-clock time when
sampling finished. Use a positive interval and compare counters from the same run.

For a single branch, use the stage's `receivedByChannel` or `emittedByChannel`
with the channel's `StromPath`. For example, `fetch.emittedByChannel[snapshot.channel("products").path]`
excludes products sent by `lookup`. Counts include all workers and start at zero
for every declared port. `received` and `emitted` are the sums of those counts.

## Where did the time go?

`WorkerSnapshot.timing` splits elapsed time inside `work` into four disjoint
parts: a receive pending, a send pending, both at once, or neither (processing).
Concurrent operations of the same kind count once. Pending time includes channel
and scheduling overhead, even for operations that don't suspend. Processing
includes external I/O. A child coroutine may still be doing useful work while
another has an operation pending. Sum durations across workers before computing
stage percentages. Cleanup is outside these timings.

`ChannelSnapshot.bufferTiming` measures time empty, partially filled and full
from channel startup until drained or cancelled. It tracks the buffer itself,
so items reserved by an iterator no longer count as buffered. A rendezvous
channel has no buffer and reports `null`.

`ExecutionSnapshot.cleanup` counts finished `onCleanup` and `onUndelivered`
calls, including failed attempts. `totalNanos` adds their elapsed times, so
parallel callbacks can total more than the duration of the run. See
`cleanupFailures` for exceptions. These counters retain no per-item history.

## Where is a run stuck?

`lastSentAt` records the last successful send and `lastReceivedAt` records when
a consumer last took an item. Both start as null. A stage's `lastProgressAt`
tracks the latest of those operations across its ports. A DAG reports the latest
progress of its children. Waiting for a queue or processing a long request does
not advance these timestamps.

`ChannelSnapshot.status` describes the queue lifecycle:

| Status | Meaning |
| --- | --- |
| `OPEN` | Producers haven't all finished. Sends fail if all consumers have returned. |
| `DRAINING` | Producers finished but consumers still have items to take. |
| `CLOSED` | Producers finished and no items remain outstanding. |
| `CANCELLED` | The run stopped before the queue closed normally. |

Inspect `execution.snapshot().channel("ids")`. A sustained full `estimatedDepth`
with `pendingSends > 0` suggests downstream backpressure. `outstanding` counts
items from send registration until the consumer calls `next()` or the item is
discarded. It includes blocked sends, so it can exceed capacity. `estimatedDepth`
subtracts pending sends from `outstanding` and limits the result to the buffer's
capacity. A cancelled receive can discard an item after a successful send, so
`sent - received` can stay positive even when the queue is empty. In-flight
operations and independently sampled counters can still cause brief inaccuracies.

If all stages have finished but the run is still active, check `pendingCleanup`
on each channel. It counts discarded items waiting for `onUndelivered` plus
those whose callback is still running, even on a `CLOSED` or `CANCELLED`
channel. These items no longer count toward `outstanding` or `estimatedDepth`.
Each batch counts as one channel item. A callback that throws leaves the
backlog and appears in `cleanupFailures`.

Inspect `root.child("fetch")` on the snapshot for
timestamps, worker counts and throughput counters. Calling `dag("resolve")`
inside `dag("catalog")` groups its stages under `catalog/resolve` in the same
snapshot tree. The nested DAG runs and fails with its parent.

Snapshot paths include the root name. For example, in the catalog export:

```kotlin
val misses = snapshot.channel("resolve/misses")           // catalog/resolve/misses
val fetch = snapshot.root.child("resolve").child("fetch") // catalog/resolve/fetch
```

`channel()` takes a path relative to the root. `child()` takes one immediate
child name at a time. Micrometer uses `dag=catalog` and root-relative tags
such as `channel=resolve/misses` and `stage=resolve/fetch`.

For a stage with parallel workers, inspect `root.child("fetch").workerSnapshots`.
Each entry describes one invocation of `work`, including its path, status,
start and finish times, transfer counters and `lastProgressAt`. A healthy peer
can keep the stage moving while another worker stalls. Check `pendingOperations`
for the channel path, direction and start time of each in-flight send or read.
Structured child coroutines share their worker, so a merge can show two reads
at once. A read stops waiting when `hasNext()` returns; only `next()` counts as
progress. An empty list says nothing about HTTP calls or other work outside Strom.

## How do I inspect concurrent runs?

Share one optional registry across the executions you want to observe:

```kotlin
import strom.ExecutionRegistry
import strom.format
import kotlin.time.Duration.Companion.minutes

val registry = ExecutionRegistry(retention = 5.minutes, maxRetainedExecutions = 1000)
val execution = products.start(scope, registry)
for (run in registry.summaries()) {
    println("${run.topology.name} ${run.id}: ${run.status}")
}
execution.await()
println(registry.snapshot(execution.id)?.format())
```

`products.run(registry)` also registers the execution. Use `summaries()` for
running and retained runs or `summary(id)` for one. Both read root status,
timestamps and cleanup failures without sampling workers or channels. Check
`isFinal` to tell whether the outcome has settled.

For full details, `runningSnapshots()` samples the runs present when the query
starts; they can finish while it samples them.
`ExecutionRegistry()` keeps the latest 1,000 final snapshots in memory for up
to seven days. Restarting the application clears the history.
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
import kotlinx.coroutines.launch
import strom.ConsumerShutdownTimeoutException
import strom.SubscriptionOverflowException

val alerts = registry.subscribe("alerts", capacity = 100)
val reader = applicationScope.launch {
    try {
        for (snapshot in alerts) {
            snapshot.firstFailure?.let {
                println("${snapshot.id} failed at ${it.path}: ${it.message}")
            }
            snapshot.cleanupFailures.fatal?.let {
                println("${snapshot.id} cleanup failed at ${it.path.format(includeTypes = true)}: ${it.message}")
            }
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
which takes precedence over shutdown errors.

- On timeout, `shutdown` requests reader cancellation and throws
  `ConsumerShutdownTimeoutException`. Its `discarded` property counts queued
  events only. Kotlin cannot forcibly stop non-cooperative code.
- If the reader exits early with queued events, `shutdown` throws
  `IllegalStateException` with the discarded count in its message.

Neither count includes events the reader already took. Handle reader failures
in the reader's scope: `shutdown` joins the job without rethrowing its failure.

## Executable examples

- [BlueprintTest](src/test/kotlin/strom/BlueprintTest.kt): shared stage progress across workers and independent counts across executions.
- [PipelineTest](src/test/kotlin/strom/PipelineTest.kt): timed batches, competing workers, cache hits bypassing batched misses, shared outputs and an error writer.
- [ExecutionTest](src/test/kotlin/strom/ExecutionTest.kt): backpressure, concurrent runs, supervision, cancellation, multiple inputs, parallel producers and invalid graphs.
- [OwnershipTest](src/test/kotlin/strom/OwnershipTest.kt): undelivered items during cancellation, iterator abandonment and rejected sends.
- [UploadTest](src/test/kotlin/strom/UploadTest.kt): real temporary files and a simulated upload service. The uploader deletes files it receives; the application owns cleanup of unconsumed files on cancellation.
