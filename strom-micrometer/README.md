# Strom metrics

`strom-micrometer` reports concurrent executions to a Micrometer `MeterRegistry`.
It depends on [strom-core](../strom-core/README.md) and Micrometer Core. The
application chooses the exporter and its publishing interval.

## Attach once, before starting runs

Add `strom-micrometer` to `build.gradle.kts`. It includes `strom-core`.

```kotlin
dependencies {
    implementation("io.github.strom-kt:strom-micrometer:0.5.0")
}
```

The example below assumes an application-owned, supervised `applicationScope` with a regular
dispatcher, a `meterRegistry`, and a `pipeline` defined with `dag`.

```kotlin
import kotlinx.coroutines.launch
import kotlin.time.Duration.Companion.seconds
import strom.ExecutionRegistry
import strom.micrometer.StromMetrics

val executions = ExecutionRegistry()
val metrics = StromMetrics(executions, meterRegistry, applicationScope)
val sampler = applicationScope.launch {
    metrics.collectEvery(15.seconds)
}

// Use the same registry for each request or batch.
pipeline.run(executions)

// At application shutdown, after the runs finish, before cancelling applicationScope:
metrics.shutdown()
sampler.join()
```

Alternatively call `metrics.collect()` from your scheduler. `collectEvery` samples
immediately, then waits the specified interval between samples. Cancelling the
sampler removes live gauges without resetting counters or stopping the completion
reader. After `sampler.cancelAndJoin()`, a manual `collect()` or a new sampler
registers gauges again for live runs. If you use an external scheduler, Strom
cannot detect when it stops. A separate coroutine in `applicationScope`
consumes final snapshots, including runs that finish between samples. It never
replays retained history. `await()` on a DAG guarantees enqueueing to a healthy
subscription, not that Micrometer has processed the event yet.

Use one collector per meter namespace. `close()` stops accepting events without
waiting. `shutdown(timeout = 1.seconds)` also waits for the reader to drain.
Stopping removes live gauges and leaves counters and timers in the registry.
Once the reader stops because its scope was cancelled, `collect()` does nothing.
If the completion reader fails, subsequent `collect()` calls rethrow the cause
so an external scheduler can report the failure.
If the completion queue fills (`capacity = 1000` by default), accepted events
drain and collection stops. `collect`, `collectEvery` and `shutdown` surface
`SubscriptionOverflowException`. Treat the resulting gap as lost metrics.

## Monitor concurrent runs

Create one `PipelineMonitor` at application startup. Give it your `MeterRegistry`
and an application scope backed by a `SupervisorJob` so a monitoring failure
doesn't cancel pipeline runs.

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

Call `monitor.runTwice(pipeline)` with the [two-stage pipeline](../README.md#example-1-simple-dag-with-2-stages-and-1-channel).
Handle pipeline failures at the call site. Call `monitor.shutdown()` separately
at application shutdown, after all runs finish and before cancelling the scope.
Shutdown can throw a monitoring error, so don't put it in a run's `finally` block.

Both short runs can finish between the 15-second samples, so `strom.channel.depth`
may never appear. The completion subscriber still records both runs in the
`strom.execution.duration` timer by the time `shutdown()` returns successfully.

## Read the meters

Every meter has a `dag` tag. Stage and channel meters also carry the respective
`stage` or `channel` path relative to the root, such as `resolve/fetch`. Keep
names stable across requests. UUIDs, worker numbers and exceptions stay in snapshots.

| Meter | Meaning |
| --- | --- |
| `strom.execution.duration` | Timer by `outcome`: `completed`, `failed`, `cancelled`. Its count gives execution totals. A run cancelled before starting records zero duration. |
| `strom.execution.cleanup.failures`, `strom.execution.cleanup.fatal` | Ordinary cleanup exceptions and runs with a fatal cleanup error, respectively. |
| `strom.stage.failures` | Executions whose `firstFailure` identifies this stage, including failures during stage initialization. Excludes DAG resource and cleanup failures. |
| `strom.stage.received`, `strom.stage.emitted` | Messages taken and sent by the stage. |
| `strom.channel.sent`, `strom.channel.received` | Messages sent and taken on the channel. Use rates of these counters for throughput. |

To catch all failed runs, alert on increases in the `strom.execution.duration`
timer count with `outcome=failed`. Use `strom.stage.failures` and
`strom.execution.cleanup.fatal` to diagnose the cause. For example, if only
stage cleanup throws a JVM `Error`, the stage shows `FAILED` in the snapshot
and the fatal cleanup counter increases, but `strom.stage.failures` does not.

Counters add only the change since the last sample of each execution, including
its final remainder. Gauges below describe the most recent live sample. They
return to zero on the next sample without matching activity. Ages are seconds.

| Gauge | Aggregation across executions |
| --- | --- |
| `strom.execution.running`, `strom.stage.instances`, `strom.stage.workers.active` | Counts of live runs, running stage instances and active worker invocations. |
| `strom.execution.progress.age.max`, `strom.stage.worker.progress.age.max` | Longest time since a transfer, or since start if none. A waiting worker is still active. |
| `strom.channel.depth`, `strom.channel.full`, `strom.channel.empty` | Total estimated depth and counts of full or empty live buffers. Rendezvous channels have no buffer. |
| `strom.channel.pending.sends`, `strom.channel.pending.receives` | Total in-flight operations. |
| `strom.channel.pending.cleanup` | Discarded items queued for or running `onUndelivered`, including on closed, cancelled and rendezvous channels. |
| `strom.channel.send.age.max`, `strom.channel.receive.age.max` | Age of the oldest pending operation in each direction. |

The `progress.age.max` gauges measure channel activity. [Stage progress](../strom-core/README.md#how-much-work-is-left)
reported with `setProgressTotal` or `addProgress` doesn't reset those ages or create
additional meters.

A sustained full buffer with an aging send suggests backpressure. Inspect the
individual execution snapshots to see which workers and channels belong to the
same run. Aggregates alone cannot establish a deadlock.
