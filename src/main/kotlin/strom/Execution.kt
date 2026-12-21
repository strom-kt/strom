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

class DagExecution internal constructor(
    private val root: Node,
    private val channels: List<Connection<*>>,
    private val job: Deferred<Unit>,
) {
    val id: UUID = UUID.randomUUID()
    suspend fun await() = job.await()
    fun cancel() = job.cancel()
    fun snapshot() = ExecutionSnapshot(id, root.snapshot(), channels.map { it.snapshot() })
}

data class ExecutionSnapshot(val id: UUID, val root: NodeSnapshot, val channels: List<ChannelSnapshot>) {
    fun channel(path: String) = channels.single { it.path == "${root.path}/$path" }
}

enum class Status { PENDING, RUNNING, COMPLETED, FAILED, CANCELLED }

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
    val closed: Boolean,
) {
    val estimatedDepth: Long get() = (sent - received).coerceIn(0L, capacity.toLong())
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
    private val active = AtomicInteger()
    @Volatile private var status = Status.PENDING
    @Volatile private var startedAt: Instant? = null
    @Volatile private var finishedAt: Instant? = null

    fun add(name: String, workers: Int): Node {
        require(children.none { it.name == name }) { "Duplicate node: $path/$name" }
        return Node(name, workers, "$path/$name").also { children.add(it) }
    }

    suspend fun execute(): Unit {
        startedAt = Instant.now()
        status = Status.RUNNING
        try {
            val stage = operation
            coroutineScope {
                if (stage == null) {
                    children.map { async(CoroutineName(it.path)) { it.execute() } }.awaitAll()
                } else {
                    List(workers) {
                        async {
                            active.incrementAndGet()
                            try {
                                stage.run()
                            } catch (cause: CancellationException) {
                                if (!isActive) throw cause
                                throw StageExecutionException(path, cause)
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
            throw failure
        } finally {
            finishedAt = Instant.now()
        }
    }

    fun cancelPending() {
        if (status == Status.PENDING) status = Status.CANCELLED
        children.forEach { it.cancelPending() }
    }

    fun snapshot(): NodeSnapshot = NodeSnapshot(
        path, status, startedAt, finishedAt, workers, active.get(), received.get(), emitted.get(),
        children.map { it.snapshot() },
    )
}
