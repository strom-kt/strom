package strom

import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import java.time.Instant
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

public enum class Operation { SEND, RECEIVE }

public class PendingOperation internal constructor(
    public val operation: Operation,
    public val channelPath: StromPath,
    /** Wall-clock estimate derived from elapsed wait time. A clock adjustment can shift it between samples. */
    public val since: Instant,
)

/**
 * Disjoint elapsed times inside `work`, excluding cleanup. Pending operations include scheduling
 * time. Concurrent operations of the same kind count once; overlapping sends and receives count
 * only toward [bothNanos].
 */
public class WorkerTiming internal constructor(
    public val receivingNanos: Long,
    public val sendingNanos: Long,
    public val bothNanos: Long,
    /** Time without a pending Strom operation, including external I/O. This is not CPU time. */
    public val processingNanos: Long,
)

public class WorkerSnapshot internal constructor(
    public val path: StromPath,
    public val status: Status,
    public val startedAt: Instant?,
    public val finishedAt: Instant?,
    /** Last successful send or item taken, or null before the first transfer. */
    public val lastProgressAt: Instant?,
    public val received: Long,
    public val emitted: Long,
    /** Includes operations in structured child coroutines, so a worker can have several pending at once. */
    public val pendingOperations: List<PendingOperation>,
    public val timing: WorkerTiming,
)

// Children inherit the same worker and can operate on several ports concurrently.
internal class Worker(
    val stage: Node,
    val path: StromPath,
) : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<Worker>

    class Pending(
        val operation: Operation,
        val channel: StromPath,
        val startedNanos: Long,
    )

    @Volatile private var working = false

    fun canUsePortsOf(node: NodePlan): Boolean = stage.plan === node && working

    lateinit var report: ExecutionReport
        private set
    private lateinit var workJob: Job

    fun canPark(
        job: Job,
        timer: Job?,
    ): Boolean = job === workJob && job.children.none { it !== timer }

    @Volatile private var status = Status.PENDING
    val completed: Boolean get() = status == Status.COMPLETED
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

    suspend fun execute(
        work: Work,
        report: ExecutionReport,
        parent: StageScope,
    ) {
        synchronized(this) {
            startedAt = Instant.now()
            status = Status.RUNNING
            since = System.nanoTime()
            working = true
        }
        this.report = report
        val scope = WorkerScope(parent, this)
        try {
            report.runScope(path) {
                workJob = coroutineContext.job
                work.block(scope)
            }
        } finally {
            synchronized(this) {
                account()
                working = false
            }
            scope.cleanup(path, report)
            val outcome = when {
                currentCoroutineContext().isActive -> Status.COMPLETED
                report.failed(path) -> Status.FAILED
                else -> Status.CANCELLED
            }
            synchronized(this) {
                finishedAt = Instant.now()
                status = outcome
            }
            report.signalPause()
        }
    }

    @Synchronized fun cancelPending() {
        if (status == Status.PENDING) status = Status.CANCELLED
    }

    @Synchronized fun begin(
        operation: Operation,
        channel: StromPath,
    ): Pending {
        account()
        if (operation == Operation.SEND) sends++
        return Pending(operation, channel, since).also { pending.add(it) }
    }

    @Synchronized fun end(
        operation: Pending,
        sentAt: Instant? = null,
    ) {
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
        val operations = if (pending.isEmpty()) {
            emptyList()
        } else {
            buildList(pending.size) {
                val now = Instant.now()
                pending.mapTo(this) { PendingOperation(it.operation, it.channel, now.minusNanos(since - it.startedNanos)) }
            }
        }
        return WorkerSnapshot(
            path,
            status,
            startedAt,
            finishedAt,
            lastProgressAt,
            received,
            emitted,
            operations,
            WorkerTiming(receiving, sending, both, processing),
        )
    }
}
