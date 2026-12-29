package strom

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import java.time.Instant
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

public enum class Operation { SEND, RECEIVE }

public data class PendingOperation(val operation: Operation, val channelPath: String, val since: Instant)

/** Disjoint elapsed times in work, excluding cleanup. Pending operations include scheduling time. */
public data class WorkerTiming(
    val receivingNanos: Long = 0,
    val sendingNanos: Long = 0,
    val bothNanos: Long = 0,
    val processingNanos: Long = 0,
)

public data class WorkerSnapshot(
    val path: String,
    val status: Status,
    val startedAt: Instant?,
    val finishedAt: Instant?,
    val lastProgressAt: Instant?,
    val received: Long,
    val emitted: Long,
    val pendingOperations: List<PendingOperation>,
    val timing: WorkerTiming = WorkerTiming(),
)

// Children inherit the same worker and can operate on several ports concurrently.
internal class Worker(
    val stage: Node,
    val number: Int,
) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<Worker>

    class Pending(val operation: Operation, val channel: String, val startedNanos: Long)

    val path = "${stage.path}/worker-$number"
    val cleanupPath = "${stage.cleanupPath}/worker:$number"
    @Volatile private var working = false

    fun canUsePortsOf(node: NodePlan): Boolean = stage.plan === node && working

    private var status = Status.PENDING
    private var startedAt: Instant? = null
    private var finishedAt: Instant? = null
    private var lastProgressAt: Instant? = null
    private var received = 0L
    private var emitted = 0L
    private val pending = mutableListOf<Pending>()
    private var sends = 0
    private var since = 0L
    private var receiving = 0L
    private var sending = 0L
    private var both = 0L
    private var processing = 0L

    // Charge the interval before changing pending operations, once even for concurrent children.
    private fun account() {
        val now = System.nanoTime()
        val elapsed = now - since
        since = now
        when {
            pending.isEmpty() -> processing += elapsed
            sends == 0 -> receiving += elapsed
            sends == pending.size -> sending += elapsed
            else -> both += elapsed
        }
    }

    suspend fun execute(work: Work, report: ExecutionReport, parent: StageScope) {
        synchronized(this) {
            startedAt = Instant.now()
            status = Status.RUNNING
            since = System.nanoTime()
            working = true
        }
        val scope = WorkerScope(parent)
        try {
            report.runScope(stage, this) { work.block(scope) }
        } finally {
            synchronized(this) {
                account()
                working = false
            }
            scope.cleanup(cleanupPath, report)
            val outcome = when {
                currentCoroutineContext().isActive -> Status.COMPLETED
                report.failed(cleanupPath) -> Status.FAILED
                else -> Status.CANCELLED
            }
            synchronized(this) {
                finishedAt = Instant.now()
                status = outcome
            }
        }
    }

    @Synchronized fun cancelPending() {
        if (status == Status.PENDING) status = Status.CANCELLED
    }

    @Synchronized fun begin(operation: Operation, channel: String): Pending {
        account()
        if (operation == Operation.SEND) sends++
        return Pending(operation, channel, since).also { pending.add(it) }
    }

    @Synchronized fun end(operation: Pending, sentAt: Instant? = null) {
        account()
        if (operation.operation == Operation.SEND) sends--
        pending.remove(operation)
        if (sentAt != null) {
            emitted++
            advanceTo(sentAt)
        }
    }

    @Synchronized fun received(now: Instant) {
        received++
        advanceTo(now)
    }

    private fun advanceTo(now: Instant) {
        if (lastProgressAt == null || now > lastProgressAt) lastProgressAt = now
    }

    @Synchronized fun snapshot(): WorkerSnapshot {
        if (working) account()
        // Anchor monotonic wait durations to the current wall clock, which may have shifted since startup.
        val operations = if (pending.isEmpty()) emptyList() else buildList(pending.size) {
            val now = Instant.now()
            pending.mapTo(this) { PendingOperation(it.operation, it.channel, now.minusNanos(since - it.startedNanos)) }
        }
        return WorkerSnapshot(
            path, status, startedAt, finishedAt, lastProgressAt, received, emitted, operations,
            WorkerTiming(receiving, sending, both, processing),
        )
    }
}
