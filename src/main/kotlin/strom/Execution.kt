package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.isActive
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

class DagExecution internal constructor(
    private val root: Node,
    private val channels: List<Connection<*>>,
    private val job: Deferred<Unit>,
    private val report: ExecutionReport,
) {
    val id: UUID = report.id
    suspend fun await() = job.await()
    fun cancel() = job.cancel()
    fun snapshot() = ExecutionSnapshot(
        id, root.snapshot(), channels.map { it.snapshot() }, report.firstFailure.get(), Instant.now(),
    )
}

data class ExecutionSnapshot(
    val id: UUID,
    val root: NodeSnapshot,
    val channels: List<ChannelSnapshot>,
    val firstFailure: Failure?,
    val capturedAt: Instant,
) {
    fun channel(path: String) = channels.single { it.path == "${root.path}/$path" }
}

data class Failure(
    val stagePath: String,
    val worker: Int?,
    val exceptionType: String,
    val message: String?,
    val occurredAt: Instant,
) {
    val path: String get() = if (worker == null) stagePath else "$stagePath/worker-$worker"
}

internal class ExecutionReport {
    val id: UUID = UUID.randomUUID()
    val firstFailure = AtomicReference<Failure?>(null)

    fun record(path: String, worker: Int?, cause: Throwable) {
        firstFailure.compareAndSet(null, Failure(path, worker, cause.javaClass.name, cause.message, Instant.now()))
    }
}

enum class Status { PENDING, RUNNING, COMPLETED, FAILED, CANCELLED }
enum class ChannelStatus { OPEN, DRAINING, CLOSED, CANCELLED }

class StageExecutionException(val stagePath: String, cause: CancellationException) :
    IllegalStateException("Stage $stagePath threw a cancellation exception while its worker was active", cause)

data class NodeSnapshot(
    val path: String,
    val status: Status,
    val startedAt: Instant?,
    val finishedAt: Instant?,
    val workers: Int,
    val activeWorkers: Int,
    val received: Long,
    val emitted: Long,
    val children: List<NodeSnapshot>,
    val lastProgressAt: Instant?,
) {
    fun child(name: String) = children.single { it.path == "$path/$name" }
}

data class ChannelSnapshot(
    val path: String,
    val capacity: Int,
    val producers: List<String>,
    val consumers: List<String>,
    val sent: Long,
    val received: Long,
    val pendingSends: Int,
    val pendingReceives: Int,
    val status: ChannelStatus,
    val outstanding: Long,
    val lastSentAt: Instant?,
    val lastReceivedAt: Instant?,
) {
    val estimatedDepth: Long get() = (sent - received).coerceIn(0L, capacity.toLong())
}

// Concurrent workers can publish their timestamps in a different order than they sampled them.
internal fun AtomicReference<Instant?>.advanceTo(time: Instant) {
    updateAndGet { previous -> if (previous == null || time > previous) time else previous }
}

internal class Node(val name: String, private val workers: Int = 0, val path: String = name) {
    init {
        require(name.isNotBlank() && '/' !in name) { "Invalid node name: $name" }
    }

    private val children = mutableListOf<Node>()
    val inputs = mutableSetOf<Connection<*>>()
    val outputs = mutableSetOf<Connection<*>>()
    var operation: Stage? = null
    val received = AtomicLong()
    val emitted = AtomicLong()
    val lastProgressAt = AtomicReference<Instant?>()
    private val active = AtomicInteger()
    @Volatile private var status = Status.PENDING
    @Volatile private var startedAt: Instant? = null
    @Volatile private var finishedAt: Instant? = null

    fun add(name: String, workers: Int): Node {
        require(children.none { it.name == name }) { "Duplicate node: $path/$name" }
        return Node(name, workers, "$path/$name").also { children.add(it) }
    }

    suspend fun execute(report: ExecutionReport): Unit {
        startedAt = Instant.now()
        status = Status.RUNNING
        try {
            val stage = operation
            coroutineScope {
                if (stage == null) {
                    children.map { child ->
                        async(CoroutineName("${report.id}/${child.path}")) { child.execute(report) }
                    }.awaitAll()
                } else {
                    List(workers) { index ->
                        val worker = index + 1
                        async(CoroutineName("${report.id}/$path/worker-$worker")) {
                            active.incrementAndGet()
                            try {
                                stage.run()
                            } catch (cause: Throwable) {
                                if (cause is CancellationException && !isActive) throw cause
                                report.record(path, worker, cause)
                                if (cause is CancellationException) throw StageExecutionException(path, cause)
                                throw cause
                            } finally {
                                active.decrementAndGet()
                            }
                        }
                    }.awaitAll()
                }
            }
            inputs.forEach { it.consumerFinished() }
            outputs.forEach { it.producerFinished() }
            status = Status.COMPLETED
        } catch (failure: Throwable) {
            status = if (failure is CancellationException) Status.CANCELLED else Status.FAILED
            // Queue validation can fail after all workers have returned.
            if (status == Status.FAILED && operation != null) report.record(path, null, failure)
            throw failure
        } finally {
            finishedAt = Instant.now()
        }
    }

    fun cancelPending() {
        if (status == Status.PENDING) status = Status.CANCELLED
        children.forEach { it.cancelPending() }
    }

    fun snapshot(): NodeSnapshot {
        val nested = children.map { it.snapshot() }
        val progress = if (nested.isEmpty()) lastProgressAt.get() else nested.mapNotNull { it.lastProgressAt }.maxOrNull()
        return NodeSnapshot(
            path, status, startedAt, finishedAt, workers, active.get(), received.get(), emitted.get(), nested, progress,
        )
    }
}
