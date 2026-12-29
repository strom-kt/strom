package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.InternalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import java.time.Instant
import java.util.IdentityHashMap
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.EmptyCoroutineContext

public class DagExecution internal constructor(
    public val topology: DagTopology,
    private val root: Node,
    private val channels: List<Queue<*>>,
    private val job: Deferred<ExecutionSnapshot>,
    private val report: ExecutionReport,
    private val notified: Deferred<Unit>?,
) {
    public val id: UUID = report.id
    private val result = lazy { capture(isFinal = true) }
    internal val finalSnapshot: ExecutionSnapshot by result

    /**
     * Returns the final snapshot on success. If the execution fails and cancels the caller,
     * this wait can throw [CancellationException] before it reports [DagExecutionException].
     * Catch the failure outside the owning `coroutineScope`, or start the execution in a
     * `supervisorScope` to handle it here. Prefer [Dag.run] when no live handle is needed.
     */
    public suspend fun await(): ExecutionSnapshot {
        notified?.await()
        return job.await()
    }
    public fun cancel(): Unit = job.cancel()
    public fun snapshot(): ExecutionSnapshot = if (result.isInitialized()) finalSnapshot else capture(isFinal = false)

    internal fun summary(): ExecutionSummary =
        if (result.isInitialized()) finalSnapshot.summary() else root.summary(topology, report)

    private fun capture(isFinal: Boolean): ExecutionSnapshot = ExecutionSnapshot(
        id = id,
        topology = topology,
        isFinal = isFinal,
        root = root.snapshot(),
        channels = buildList(channels.size) {
            channels.forEachIndexed { index, queue -> add(queue.snapshot(topology.channels[index])) }
        },
        firstFailure = report.firstFailure.get(),
        cleanupFailures = report.cleanupFailures.get(),
        cleanup = CleanupStats(report.callbacks.get(), report.undelivered.get(), report.cleanupNanos.get()),
        capturedAt = Instant.now(),
    )
}

/** An execution failure with the original cause and the snapshot taken after cleanup. */
public class DagExecutionException internal constructor(
    public val snapshot: ExecutionSnapshot,
    cause: Throwable,
) : RuntimeException(snapshot.format(), cause)

/** Strom returns snapshots with immutable collections, including those in nested nodes and workers. */
public data class ExecutionSnapshot(
    val id: UUID,
    val topology: DagTopology,
    val root: NodeSnapshot,
    val channels: List<ChannelSnapshot>,
    val firstFailure: Failure?,
    val capturedAt: Instant,
    val cleanupFailures: CleanupFailures = CleanupFailures(),
    val cleanup: CleanupStats = CleanupStats(),
    /** Only true for the settled outcome. A live sample can observe a terminal root while sampling children. */
    val isFinal: Boolean = false,
) {
    /** Looks up a channel by [path] relative to the DAG root, for example `resolve/misses`. */
    public fun channel(path: String): ChannelSnapshot = channels.firstOrNull { it.path == "${root.path}/$path" }
        ?: throw NoSuchElementException("No channel at ${root.path}/$path")
}

/** Completed callback attempts, including failures. Durations add across concurrent callbacks. */
public data class CleanupStats(val callbacks: Long = 0, val undelivered: Long = 0, val totalNanos: Long = 0)

/** [count] includes all ordinary exceptions. [entries] holds the first ten, in recording order. */
public data class CleanupFailures(
    val count: Long = 0,
    val entries: List<CleanupFailure> = emptyList(),
    val fatal: CleanupFailure? = null,
) {
    public val first: CleanupFailure? get() = entries.firstOrNull()
    public val omitted: Long get() = count - entries.size
}

private const val CLEANUP_LIMIT = 10
private const val MESSAGE_LIMIT = 1024

// A custom message getter can itself throw. Diagnostics must not interrupt cleanup.
private fun Throwable.safeMessage(): String? = runCatching { message }.getOrNull()?.take(MESSAGE_LIMIT)

/** [path] identifies the resource owner, for example `dag:export/stage:fetch/worker:1`. */
public data class CleanupFailure(
    val path: String,
    val exceptionType: String,
    val message: String?,
    val occurredAt: Instant,
)

public data class Failure(
    /** Full path of the failing stage, or of the DAG if its resource initialization failed. */
    val stagePath: String,
    val worker: Int?,
    val exceptionType: String,
    val message: String?,
    val occurredAt: Instant,
) {
    public val path: String get() = if (worker == null) stagePath else "$stagePath/worker-$worker"
}

internal class ExecutionReport {
    val id: UUID = UUID.randomUUID()
    val firstFailure = AtomicReference<Failure?>(null)
    val cleanupFailures = AtomicReference(CleanupFailures())
    val callbacks = AtomicLong()
    val undelivered = AtomicLong()
    val cleanupNanos = AtomicLong()
    private val failures = mutableListOf<Throwable>()
    private val failedPaths = mutableSetOf<String>()
    private val deferredErrors = mutableListOf<Error>()
    private var fatalCount = 0
    private lateinit var execution: Job

    suspend fun execute(root: Node): Unit = coroutineScope {
        execution = coroutineContext.job
        root.execute(this@ExecutionReport)
    }

    // A normal completion handler runs after children finish. Signal the rest of the graph
    // when this scope starts failing, before a child can wait for a sibling during cleanup.
    @OptIn(InternalCoroutinesApi::class)
    suspend fun runScope(node: Node, worker: Worker?, block: suspend CoroutineScope.() -> Unit) {
        val parent = currentCoroutineContext().job
        var reported: CancellationException? = null
        try {
            coroutineScope {
                coroutineContext.job.invokeOnCompletion(onCancelling = true) { cause ->
                    // A local timeout escapes as cancellation while the enclosing job is still active.
                    if (cause != null && (cause !is CancellationException || parent.isActive)) {
                        reported = record(node, worker, cause)
                    }
                }
                block()
            }
        } catch (cause: Throwable) {
            reported?.let { cancellation ->
                // A child can fail while unwinding a local timeout. Kotlin then throws the
                // child's failure from coroutineScope instead of the original cancellation.
                val original = checkNotNull(cancellation.cause)
                if (cause !is CancellationException && !cause.containsFailure(original) && !original.containsFailure(cause)) {
                    synchronized(this) { failures.add(cause) }
                }
                throw cancellation
            }
            if (cause is CancellationException && !parent.isActive) throw cause
            throw record(node, worker, cause)
        }
    }

    fun recordCleanup(path: String, cause: Throwable, deferFatal: Boolean = false) {
        fun summary() = CleanupFailure(path, cause.javaClass.name, cause.safeMessage(), Instant.now())
        if (cause is Error) {
            val fatal = if (cleanupFailures.get().fatal == null) summary() else null
            synchronized(this) {
                cleanupFailures.updateAndGet { if (it.fatal == null) it.copy(fatal = fatal) else it }
                if (!deferFatal) failedPaths.add(path)
                // Deferred channel errors must never crowd out the error that cancels the execution.
                if (deferFatal) {
                    if (deferredErrors.size + fatalCount < CLEANUP_LIMIT) deferredErrors.add(cause)
                } else if (fatalCount < CLEANUP_LIMIT) {
                    if (deferredErrors.size + fatalCount == CLEANUP_LIMIT) deferredErrors.removeLast()
                    failures.add(cause)
                    fatalCount++
                }
            }
            if (!deferFatal) execution.cancel()
        } else {
            val entry = if (cleanupFailures.get().entries.size < CLEANUP_LIMIT) summary() else null
            cleanupFailures.updateAndGet {
                val entries = if (entry != null && it.entries.size < CLEANUP_LIMIT) {
                    java.util.List.copyOf(it.entries + entry)
                } else it.entries
                it.copy(count = it.count + 1, entries = entries)
            }
        }
    }

    fun record(node: Node, worker: Worker?, cause: Throwable): CancellationException {
        val path = node.path
        var failure = cause
        while (failure is DagExecutionException || failure is StageExecutionException) {
            failure = failure.cause ?: break
        }
        val propagated = if (cause is CancellationException) StageExecutionException(path, cause) else cause
        val details = Failure(path, worker?.number, failure.javaClass.name, failure.safeMessage(), Instant.now())
        synchronized(this) {
            failures.add(propagated)
            failedPaths.add(worker?.cleanupPath ?: node.cleanupPath)
            firstFailure.compareAndSet(null, details)
        }
        execution.cancel()
        // Propagate cancellation up the tree. Rethrow the recorded failures once, after cleanup.
        return CancellationException("Stage $path failed", propagated)
    }

    @Synchronized
    fun failed(path: String): Boolean = failedPaths.any { it == path || it.startsWith("$path/") }

    // Record the initiator before signalling cancellation. Children can finish in any order.
    fun outcome(boundary: Throwable?): Throwable? {
        if (boundary != null && boundary !is CancellationException) failures.add(boundary)
        failures.addAll(deferredErrors)
        val primary = failures.firstOrNull() ?: return boundary
        for (other in failures) {
            // Avoid duplicating Kotlin's suppressed failures or creating a cycle back to the initiator.
            if (!primary.containsFailure(other) && !other.containsFailure(primary)) primary.addSuppressed(other)
        }
        return primary
    }
}

private fun Throwable.containsFailure(target: Throwable): Boolean {
    if (this === target) return true
    val seen = IdentityHashMap<Throwable, Boolean>()
    val pending = ArrayDeque<Throwable>()
    pending.add(this)
    while (pending.isNotEmpty()) {
        val next = pending.removeLast()
        if (next === target) return true
        if (seen.put(next, true) != null) continue
        next.cause?.let { pending.add(it) }
        pending.addAll(next.suppressed)
    }
    return false
}

public enum class Status { PENDING, RUNNING, COMPLETED, FAILED, CANCELLED }
public enum class ChannelStatus { OPEN, DRAINING, CLOSED, CANCELLED }

public class StageExecutionException(public val stagePath: String, cause: CancellationException) :
    IllegalStateException("Stage $stagePath threw a cancellation exception while active", cause)

/** Work reported across one stage's workers. [total] is null until set and may be less than [current]. */
public data class Progress(val current: Long, val total: Long?)

public data class NodeSnapshot(
    val path: String,
    val status: Status,
    val startedAt: Instant?,
    val finishedAt: Instant?,
    val workers: Int,
    val activeWorkers: Int,
    val received: Long,
    val emitted: Long,
    val children: List<NodeSnapshot>,
    /** Latest channel transfer in this stage or its descendants. Reporting [progress] does not change it. */
    val lastProgressAt: Instant?,
    val workerSnapshots: List<WorkerSnapshot> = emptyList(),
    /** Messages taken by this stage across all workers, keyed by full input channel path. */
    val receivedByChannel: Map<String, Long> = emptyMap(),
    /** Successful sends by this stage across all workers, keyed by full output channel path. */
    val emittedByChannel: Map<String, Long> = emptyMap(),
    /** Last reported values across all workers, or null for DAGs and stages that never reported. */
    val progress: Progress? = null,
) {
    /** Looks up one immediate child by [name]. Chain calls for nested stages: `child("resolve").child("fetch")`. */
    public fun child(name: String): NodeSnapshot = children.firstOrNull { it.path == "$path/$name" }
        ?: throw NoSuchElementException("No stage or DAG at $path/$name")
}

/** Time by estimated buffer depth, from DAG channel startup until drained or cancelled. */
public data class BufferTiming(val emptyNanos: Long, val partialNanos: Long, val fullNanos: Long)

public data class ChannelSnapshot(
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
    /** Discarded items queued for or currently running `onUndelivered`. */
    val pendingCleanup: Long = 0,
    /** Rendezvous channels have no buffer. */
    val bufferTiming: BufferTiming? = null,
) {
    /** Exclude pending sends and items discarded after a successful send. */
    public val estimatedDepth: Long get() = (outstanding - pendingSends).coerceIn(0L, capacity.toLong())
}

// Concurrent workers can publish their timestamps in a different order than they sampled them.
internal fun AtomicReference<Instant?>.advanceTo(time: Instant) {
    updateAndGet { previous -> if (previous == null || time > previous) time else previous }
}

internal class NodePlan(
    val name: String,
    val dispatcher: CoroutineDispatcher?,
    val workers: Int = 0,
    val path: String = name,
    val cleanupPath: String = "dag:$name",
) {
    init {
        require(name.isNotBlank() && '/' !in name) { "Invalid node name: $name" }
    }

    val children = mutableListOf<NodePlan>()
    val resources = mutableListOf<Resource<*>>()
    val localChannels = mutableListOf<Connection<*>>()
    // Declaration order assigns each port its index in the execution's counter array.
    val inputs = linkedSetOf<Connection<*>>()
    val outputs = linkedSetOf<Connection<*>>()
    var operation: Stage? = null
    private var wiring = true

    fun finishWiring() { wiring = false }

    fun checkWiring() = check(wiring) { "Wiring has finished for $path" }

    fun <T> resource(create: suspend CleanupScope.() -> T): Resource<T> {
        checkWiring()
        return Resource(cleanupPath, create).also { resources.add(it) }
    }

    fun add(name: String, workers: Int, dispatcher: CoroutineDispatcher?): NodePlan {
        require(children.none { it.name == name }) { "Duplicate node: $path/$name" }
        val kind = if (workers == 0) "dag" else "stage"
        return NodePlan(name, dispatcher, workers, "$path/$name", "$cleanupPath/$kind:$name").also { children.add(it) }
    }
}

internal class Node(val plan: NodePlan, private val queues: List<Queue<*>>) {
    val path = plan.path
    val cleanupPath = plan.cleanupPath
    private val children = plan.children.map { Node(it, queues) }
    private val localChannels = plan.localChannels.map { queues[it.index] }
    val received = AtomicLongArray(plan.inputs.size)
    val emitted = AtomicLongArray(plan.outputs.size)
    val lastProgressAt = AtomicReference<Instant?>()
    private val stageProgress = if (plan.operation != null) StageProgress() else null
    private val invocations = List(plan.workers) { Worker(this, it + 1) }
    @Volatile private var status = Status.PENDING
    @Volatile private var startedAt: Instant? = null
    @Volatile private var finishedAt: Instant? = null

    fun summary(topology: DagTopology, report: ExecutionReport) = ExecutionSummary(
        report.id, topology, status, startedAt, finishedAt, report.cleanupFailures.get(), Instant.now(), isFinal = false,
    )

    fun executionContext(report: ExecutionReport) =
        CoroutineName("${report.id}/$path") + (plan.dispatcher ?: EmptyCoroutineContext)

    // A validated connection's index always addresses its own queue in this execution.
    @Suppress("UNCHECKED_CAST")
    fun <T> queue(connection: Connection<T>): Queue<T> = queues[connection.index] as Queue<T>

    suspend fun execute(report: ExecutionReport, parent: DagScope? = null): Unit {
        startedAt = Instant.now()
        status = Status.RUNNING
        try {
            val operation = plan.operation
            if (operation == null) {
                executeDag(DagScope(parent), report)
            } else {
                executeStage(operation, StageScope(path, checkNotNull(parent), checkNotNull(stageProgress)), report)
            }
            currentCoroutineContext().ensureActive()
            plan.inputs.forEach { queue(it).consumerFinished() }
            plan.outputs.forEach { queue(it).producerFinished() }
            status = Status.COMPLETED
        } catch (failure: Throwable) {
            status = if (failure is CancellationException && !report.failed(cleanupPath)) Status.CANCELLED else Status.FAILED
            // Queue validation can fail after all workers have returned.
            if (failure !is CancellationException && plan.operation != null) throw report.record(this, null, failure)
            throw failure
        } finally {
            finishedAt = Instant.now()
        }
    }

    private suspend fun executeDag(dag: DagScope, report: ExecutionReport) {
        try {
            coroutineScope {
                try {
                    if (plan.resources.isNotEmpty()) {
                        report.runScope(this@Node, null) { dag.initializeResources(plan.resources) }
                    }
                    localChannels.forEach { it.startCleanup(this, dag) }
                    coroutineScope {
                        children.map { child ->
                            async(child.executionContext(report)) { child.execute(report, dag) }
                        }.awaitAll()
                    }
                } catch (cause: Throwable) {
                    localChannels.forEach { it.cancel() }
                    throw cause
                } finally {
                    // No more senders or receivers. Join the drains before releasing shared resources.
                    localChannels.forEach { it.finishCleanup() }
                }
            }
        } finally {
            dag.cleanup(cleanupPath, report)
        }
    }

    private suspend fun executeStage(stage: Stage, scope: StageScope, report: ExecutionReport) {
        try {
            report.runScope(this, null) {
                scope.initializeResources(plan.resources)
                val work = scope.initialize(stage)
                invocations.map { worker ->
                    async(worker + CoroutineName("${report.id}/${worker.path}")) {
                        worker.execute(work, report, scope)
                    }
                }.awaitAll()
            }
        } finally {
            scope.cleanup(cleanupPath, report)
        }
    }

    fun markFailed() {
        status = Status.FAILED
    }

    fun cancelPending() {
        if (status == Status.PENDING) {
            status = Status.CANCELLED
            localChannels.forEach { it.cancel() }
        }
        invocations.forEach { it.cancelPending() }
        children.forEach { it.cancelPending() }
    }

    private fun counts(ports: Set<Connection<*>>, counters: AtomicLongArray): Map<String, Long> = buildMap(ports.size) {
        ports.forEachIndexed { index, channel -> put(channel.path, counters.get(index)) }
    }

    fun snapshot(): NodeSnapshot {
        val nested = buildList(children.size) { children.mapTo(this) { it.snapshot() } }
        val snapshots = buildList(invocations.size) { invocations.mapTo(this) { it.snapshot() } }
        val lastTransfer = if (nested.isEmpty()) lastProgressAt.get() else nested.mapNotNull { it.lastProgressAt }.maxOrNull()
        val inputs = counts(plan.inputs, received)
        val outputs = counts(plan.outputs, emitted)
        return NodeSnapshot(
            path, status, startedAt, finishedAt, plan.workers, snapshots.count { it.status == Status.RUNNING },
            inputs.values.sum(), outputs.values.sum(), nested, lastTransfer, snapshots, inputs, outputs, stageProgress?.snapshot(),
        )
    }
}
