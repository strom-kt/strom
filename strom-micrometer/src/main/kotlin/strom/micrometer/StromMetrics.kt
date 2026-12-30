package strom.micrometer

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.isActive
import kotlinx.coroutines.withTimeoutOrNull
import strom.ExecutionRegistry
import strom.ExecutionSnapshot
import strom.NodeSnapshot
import strom.NodeType
import strom.StromPath
import strom.SubscriptionOverflowException
import java.util.UUID
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import java.time.Duration as Elapsed

/**
 * Attach before starting executions. Use one collector per registry and meter namespace.
 * Construction starts a completion reader in [scope]. Call [collect] or [collectEvery] for
 * live gauges. Keep the scope alive through [shutdown] so queued completions can be recorded.
 */
public class StromMetrics(
    private val registry: ExecutionRegistry,
    private val meterRegistry: MeterRegistry,
    scope: CoroutineScope,
    capacity: Int = 1000,
) : AutoCloseable {
    private val subscription = registry.subscribe("strom-micrometer", capacity)
    private val previous = mutableMapOf<UUID, MutableMap<Pair<String, Tags>, Long>>()
    private val gauges = LiveGauges(meterRegistry)
    private var readerFailure: Throwable? = null
    private var stopped = false
    private val reader = scope.async(start = CoroutineStart.UNDISPATCHED) {
        try {
            for (snapshot in subscription) finish(snapshot)
        } catch (failure: Throwable) {
            if (failure is CancellationException && !isActive) throw failure
            synchronized(this@StromMetrics) { readerFailure = failure }
            // Overflow belongs to this subscription. Other failures retain normal scope propagation.
            if (failure !is SubscriptionOverflowException) throw failure
        } finally {
            subscription.close()
            synchronized(this@StromMetrics) {
                stopped = true
                previous.clear()
                gauges.clear()
            }
        }
    }

    /** Sample live executions. Final counters and timers arrive independently via the subscription. */
    @Synchronized public fun collect() {
        readerFailure?.let { throw it }
        if (stopped) return
        // Take the snapshots under the same lock as finish: an old sample must never
        // recreate a baseline after the final delta for that execution was recorded.
        val live = registry.runningSnapshots()
        live.forEach { recordCounters(it) }
        gauges.update(live)
    }

    /**
     * Samples immediately, then waits [interval] between samples. Cancelling just this loop
     * removes live gauges but leaves the completion reader running in its original scope.
     */
    public suspend fun collectEvery(interval: Duration) {
        require(interval.isPositive() && interval.isFinite()) { "Collection interval must be positive and finite" }
        try {
            while (reader.isActive) {
                collect()
                withTimeoutOrNull(interval) { reader.join() }
            }
            reader.await()
            readerFailure?.let { throw it }
        } finally {
            synchronized(this) { gauges.clear() }
        }
    }

    /** Stop accepting new completions. Use shutdown to wait for the queued events. */
    public override fun close(): Unit = subscription.close()

    /**
     * Stops accepting completions and waits for the reader to drain its queue. Unlike [close],
     * this also reports reader failures, including [SubscriptionOverflowException].
     * @throws strom.ConsumerShutdownTimeoutException if the reader exceeds [timeout].
     */
    public suspend fun shutdown(timeout: Duration = 1.seconds) {
        subscription.shutdown(reader, timeout)
        reader.await()
        readerFailure?.let { throw it }
    }

    @Synchronized private fun finish(snapshot: ExecutionSnapshot) {
        recordCounters(snapshot)
        previous.remove(snapshot.id)
        val root = snapshot.root
        val tags = Tags.of("dag", root.path.format())
        val end = root.finishedAt ?: snapshot.capturedAt
        val elapsed = Elapsed.between(root.startedAt ?: end, end).coerceAtLeast(Elapsed.ZERO)
        meterRegistry.timer("strom.execution.duration", tags.and("outcome", root.status.name.lowercase())).record(elapsed)
        snapshot.firstFailure?.path?.let { path ->
            val owner = if (path.last.type == NodeType.WORKER) path.parent else path
            if (owner != null && owner.last.type == NodeType.STAGE) {
                meterRegistry.counter("strom.stage.failures", tags.and("stage", owner.relativeName())).increment()
            }
        }
        if (snapshot.cleanupFailures.fatal != null) {
            meterRegistry.counter("strom.execution.cleanup.fatal", tags).increment()
        }
    }

    private fun recordCounters(snapshot: ExecutionSnapshot) {
        val baseline = previous.getOrPut(snapshot.id) { mutableMapOf() }

        fun increment(
            name: String,
            tags: Tags,
            count: Long,
        ) {
            val counter = meterRegistry.counter(name, tags)
            val delta = count - (baseline.put(name to tags, count) ?: 0L)
            if (delta > 0) counter.increment(delta.toDouble())
        }

        val root = snapshot.root
        val dag = Tags.of("dag", root.path.format())
        increment("strom.execution.cleanup.failures", dag, snapshot.cleanupFailures.count)
        root.forEachStage { stage ->
            val tags = dag.and("stage", stage.path.relativeName())
            increment("strom.stage.received", tags, stage.received)
            increment("strom.stage.emitted", tags, stage.emitted)
        }
        for (channel in snapshot.channels) {
            val tags = dag.and("channel", channel.path.relativeName())
            increment("strom.channel.sent", tags, channel.sent)
            increment("strom.channel.received", tags, channel.received)
        }
    }
}

internal fun StromPath.relativeName(): String = segments.subList(1, segments.size).joinToString("/") { it.name }

internal fun NodeSnapshot.forEachStage(action: (NodeSnapshot) -> Unit) {
    if (workers > 0) action(this) else children.forEach { it.forEachStage(action) }
}
