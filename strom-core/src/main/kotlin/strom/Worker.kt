package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.coroutineScope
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
internal class Worker(private val stagePath: String, private val number: Int) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<Worker>

    val path = "$stagePath/worker-$number"
    private var status = Status.PENDING
    private var startedAt: Instant? = null
    private var finishedAt: Instant? = null
    private var lastProgressAt: Instant? = null
    private var received = 0L
    private var emitted = 0L
    private val pending = mutableListOf<PendingOperation>()

    suspend fun execute(work: Work, report: ExecutionReport) {
        synchronized(this) {
            startedAt = Instant.now()
            status = Status.RUNNING
        }
        var outcome = Status.COMPLETED
        val scope = WorkerScope()
        try {
            coroutineScope { work.block(scope) }
        } catch (cause: Throwable) {
            if (cause is CancellationException && !currentCoroutineContext().isActive) {
                outcome = Status.CANCELLED
                throw cause
            }
            outcome = Status.FAILED
            throw report.record(stagePath, number, cause)
        } finally {
            scope.cleanup(path, report)
            if (outcome == Status.COMPLETED && !currentCoroutineContext().isActive) outcome = Status.CANCELLED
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
