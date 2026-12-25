package strom

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import java.time.Instant
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

public enum class Operation { SEND, RECEIVE }

public data class PendingOperation(val operation: Operation, val channelPath: String, val since: Instant)

public data class WorkerSnapshot(
    val path: String,
    val status: Status,
    val startedAt: Instant?,
    val finishedAt: Instant?,
    val lastProgressAt: Instant?,
    val received: Long,
    val emitted: Long,
    val pendingOperations: List<PendingOperation>,
)

// Children inherit the same worker and can operate on several ports concurrently.
internal class Worker(
    val stage: Node,
    private val number: Int,
) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<Worker>

    val path = "${stage.path}/worker-$number"
    @Volatile private var working = false

    fun canUsePortsOf(node: NodePlan): Boolean = stage.plan === node && working

    private var status = Status.PENDING
    private var startedAt: Instant? = null
    private var finishedAt: Instant? = null
    private var lastProgressAt: Instant? = null
    private var received = 0L
    private var emitted = 0L
    private val pending = mutableListOf<PendingOperation>()

    suspend fun execute(work: Work, report: ExecutionReport, parent: StageScope) {
        synchronized(this) {
            startedAt = Instant.now()
            status = Status.RUNNING
        }
        val scope = WorkerScope(parent)
        working = true
        try {
            report.runScope(stage.path, number) { work.block(scope) }
        } finally {
            working = false
            scope.cleanup("${stage.cleanupPath}/worker:$number", report)
            val outcome = when {
                currentCoroutineContext().isActive -> Status.COMPLETED
                report.failed(path) -> Status.FAILED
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

    @Synchronized fun begin(operation: Operation, channel: String): PendingOperation =
        PendingOperation(operation, channel, Instant.now()).also { pending.add(it) }

    @Synchronized fun end(operation: PendingOperation, sentAt: Instant? = null) {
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

    @Synchronized fun snapshot() = WorkerSnapshot(
        path, status, startedAt, finishedAt, lastProgressAt, received, emitted, pending.toList(),
    )
}
