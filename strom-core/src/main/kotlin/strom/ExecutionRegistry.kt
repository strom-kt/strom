package strom

import java.time.Instant
import java.util.UUID
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.TimeMark
import kotlin.time.TimeSource

/** Root execution state without sampling stages, workers or channels. The topology is shared. */
public class ExecutionSummary internal constructor(
    public val id: UUID,
    public val topology: DagTopology,
    public val status: Status,
    public val startedAt: Instant?,
    public val finishedAt: Instant?,
    public val cleanupFailures: CleanupFailures,
    public val capturedAt: Instant,
    public val isFinal: Boolean,
)

internal fun ExecutionSnapshot.summary() =
    ExecutionSummary(
        id,
        topology,
        root.status,
        root.startedAt,
        root.finishedAt,
        cleanupFailures,
        capturedAt,
        isFinal,
    )

/** Application-owned registry. Only executions explicitly started with this registry appear here. */
public class ExecutionRegistry internal constructor(
    private val retention: Duration,
    private val maxRetainedExecutions: Int,
    private val clock: TimeSource,
) {
    /**
     * Keeps completed runs until [retention] expires or [maxRetainedExecutions] forces the oldest
     * out. Neither limit applies to running executions. Zero retention disables history without
     * disabling completion subscriptions.
     */
    public constructor(retention: Duration = 7.days, maxRetainedExecutions: Int = 1000) :
        this(retention, maxRetainedExecutions, TimeSource.Monotonic)

    init {
        require(!retention.isNegative()) { "Retention cannot be negative" }
        require(maxRetainedExecutions > 0) { "maxRetainedExecutions must be positive" }
    }

    private class Entry(
        val snapshot: ExecutionSnapshot,
        val added: TimeMark,
    ) {
        val summary = snapshot.summary()
    }

    private val running = mutableMapOf<UUID, DagExecution>()
    private val finished = linkedMapOf<UUID, Entry>()
    private val subscriptions = mutableSetOf<CompletionSubscription>()

    /** Lists retained and running executions without capturing full snapshots. */
    @Synchronized public fun summaries(): List<ExecutionSummary> {
        evict()
        return buildList(finished.size + running.size) {
            finished.values.mapTo(this) { it.summary }
            running.values.mapTo(this) { it.summary() }
        }
    }

    /** Returns null for an unknown or expired execution. */
    @Synchronized public fun summary(id: UUID): ExecutionSummary? {
        evict()
        return finished[id]?.summary ?: running[id]?.summary()
    }

    /** Samples runs listed as active at the start of the query. Some may finish while being sampled. */
    public fun runningSnapshots(): List<ExecutionSnapshot> = synchronized(this) { running.values.toList() }.map { it.snapshot() }

    /** Oldest completion first. Expiration is lazy and never requires a background task. */
    @Synchronized public fun finishedSnapshots(): List<ExecutionSnapshot> {
        evict()
        return finished.values.map { it.snapshot }
    }

    /** Samples a live run or returns its retained final snapshot. Returns null for unknown or evicted IDs. */
    public fun snapshot(id: UUID): ExecutionSnapshot? {
        val execution = synchronized(this) {
            evict()
            finished[id]?.let { return it.snapshot }
            running[id]
        }
        return execution?.snapshot()
    }

    /**
     * Delivers future completions without replaying retained runs. A completion that arrives
     * while the queue is full disconnects only this subscriber. Its reader drains the queue and
     * then throws [SubscriptionOverflowException].
     */
    @Synchronized public fun subscribe(
        name: String,
        capacity: Int = 1000,
    ): CompletionSubscription {
        require(name.isNotBlank()) { "A completion consumer needs a name" }
        require(capacity in 1 until Int.MAX_VALUE) { "Expected a positive bounded capacity for $name" }
        return CompletionSubscription(name, capacity) { subscription ->
            synchronized(this) { subscriptions.remove(subscription) }
        }.also { subscriptions.add(it) }
    }

    @Synchronized internal fun register(execution: DagExecution) {
        running[execution.id] = execution
    }

    internal fun complete(snapshot: ExecutionSnapshot) {
        val subscribers = synchronized(this) {
            running.remove(snapshot.id)
            if (retention > Duration.ZERO) {
                finished[snapshot.id] = Entry(snapshot, clock.markNow())
                evict()
            }
            subscriptions.toList()
        }
        subscribers.forEach { it.offer(snapshot) }
    }

    private fun evict() {
        val entries = finished.values.iterator()
        while (entries.hasNext()) {
            val entry = entries.next()
            if (finished.size <= maxRetainedExecutions && entry.added.elapsedNow() < retention) break
            entries.remove()
        }
    }
}
