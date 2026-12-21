# Strom

Strom runs typed work queues and stages in the caller's Kotlin coroutine scope.
Use JDK 17 and `./gradlew clean test` to run the examples.

```kotlin
import strom.*

class Square(private val input: Input<Int>, private val output: Output<Int>) : Stage {
    override suspend fun run() {
        for (n in input) output.send(n * n)
    }
}

val squares = dag("squares") {
    val numbers = channel<Int>("numbers", capacity = 16)
    val results = channel<Int>("results", capacity = 8)
    stage("generate") {
        val output = out(numbers)
        Stage { for (n in 1..100) output.send(n) }
    }
    stage("square", workers = 4) { Square(from(numbers), out(results)) }
    stage("print") {
        val input = from(results)
        Stage { for (result in input) println(result) }
    }
}
```

Call `squares.run()` to wait for completion, or `val run = squares.start(scope)` to
inspect `run.snapshot()`, request cancellation with `run.cancel()` and wait with
`run.await()`. Each start rebuilds the graph. The factory runs once per step;
all its workers call `run()` on the same stage, so keep worker state local or
synchronize it. Workers compete for items. Output order can change.

## Who closes the queue?

`from` and `out` register edges during construction. Strom closes each queue
when every worker of every producer has returned successfully. A consumer can
flush a partial batch after its loop. If the last consumer returns with buffered
items or blocked sends, Strom fails the run and names the queue. Producers can
still finish cleanup after the last item is consumed, but further sends fail.
Drain independent inputs concurrently when sequential reads could block a common producer.

A worker failure stops the execution, including nested subgraphs. If a worker's
own `withTimeout` expires while its job is active, Strom reports `FAILED` with
the stage path and original exception. Cancelling the run or its parent instead
reports `CANCELLED`. Launch
independent executions under `supervisorScope` and handle each `await()` failure
there. Parent cancellation still reaches them all. Send recoverable errors as
ordinary data; fatal cancellation does not guarantee a final drain.

## Where is a run stuck?

Inspect `run.snapshot().channel("numbers")`. A sustained full `estimatedDepth`
with `pendingSends > 0` suggests downstream backpressure. Counts are sampled
independently; pending calls include in-flight operations, and cancelled queues
can discard buffered values. Inspect `root.child("square")` on the snapshot for
timestamps, worker counts and throughput counters. Subgraphs group stages in
the same tree and share the execution's failure boundary.

## Executable examples

- [PipelineTest](src/test/kotlin/strom/PipelineTest.kt): competing workers, cache hits bypassing batched misses, shared outputs and an error writer.
- [ExecutionTest](src/test/kotlin/strom/ExecutionTest.kt): backpressure, concurrent runs, supervision, cancellation, multiple inputs, parallel producers and invalid graphs.
- [UploadTest](src/test/kotlin/strom/UploadTest.kt): real temporary files and a simulated upload service. The uploader deletes files it receives; the application owns cleanup of unconsumed files on cancellation.
