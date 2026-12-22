package strom

import java.util.UUID
import kotlin.time.Duration
import kotlin.time.TimeMark
import kotlin.time.TimeSource

/** Application-owned registry. Only executions explicitly started with this registry appear here. */
public class ExecutionRegistry internal constructor(
    private val retention: Duration,
    private val maxRetainedExecutions: Int,
    private val clock: TimeSource,
) {
    public constructor(retention: Duration = Duration.ZERO, maxRetainedExecutions: Int = 1000) :
        this(retention, maxRetainedExecutions, TimeSource.Monotonic)

    init {
        require(!retention.isNegative()) { "Retention cannot be negative" }
        require(maxRetainedExecutions > 0) { "maxRetainedExecutions must be positive" }
    }

    private class Entry(val snapshot: ExecutionSnapshot, val added: TimeMark)
    private val running = mutableMapOf<UUID, DagExecution>()
    private val finished = linkedMapOf<UUID, Entry>()
    private val listeners = mutableMapOf<Any, (ExecutionSnapshot) -> Unit>()

    public fun runningSnapshots(): List<ExecutionSnapshot> =
        synchronized(this) { running.values.toList() }.map { it.snapshot() }

    /** Oldest completion first. Expiration is lazy and never requires a background task. */
    @Synchronized public fun finishedSnapshots(): List<ExecutionSnapshot> {
        evict()
        return finished.values.map { it.snapshot }
    }

    public fun snapshot(id: UUID): ExecutionSnapshot? {
        val execution = synchronized(this) {
            evict()
            finished[id]?.let { return it.snapshot }
            running[id]
        }
        return execution?.snapshot()
    }

    /** Synchronous, no replay. Different executions may notify the same listener concurrently. */
    public fun onCompletion(listener: (ExecutionSnapshot) -> Unit): AutoCloseable {
        val key = Any()
        synchronized(this) { listeners[key] = listener }
        return AutoCloseable { synchronized(this) { listeners.remove(key) } }
    }

    @Synchronized internal fun register(execution: DagExecution) {
        running[execution.id] = execution
    }

    internal fun complete(execution: DagExecution) {
        val snapshot = execution.snapshot()
        val subscribers = synchronized(this) {
            running.remove(execution.id)
            if (retention > Duration.ZERO) {
                finished[execution.id] = Entry(snapshot, clock.markNow())
                evict()
            }
            listeners.values.toList()
        }
        for (listener in subscribers) {
            try {
                listener(snapshot)
            } catch (failure: Exception) {
                System.getLogger("strom.ExecutionRegistry").log(
                    System.Logger.Level.WARNING, "Completion listener failed for ${execution.id}", failure,
                )
            }
        }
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
