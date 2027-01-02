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

    /** Requests cancellation without waiting for cleanup. [await] throws [CancellationException] on cancellation. */
    public fun cancel(): Unit = job.cancel()

    /**
     * Wait for all workers to finish or park, then run [block] and its children before resuming.
     * Returns false if execution finishes before the pause. Only one pause may be active.
     * Call from outside the execution. Sources must call [WorkerScope.pauseIfRequested];
     * sends can exceed capacity until workers park. Use `withTimeout` to bound the wait.
     * This is an in-memory pause, not a durable checkpoint.
     */
    public suspend fun withPaused(block: suspend CoroutineScope.() -> Unit): Boolean =
        coroutineScope {
            check(coroutineContext[Worker]?.report !== report) { "Cannot pause an execution from its own worker" }
            if (!job.isActive) return@coroutineScope false
            val request = PauseRequest(coroutineContext.job)
            check(report.pause.compareAndSet(null, request)) { "A pause is already in progress" }
            val completion = job.invokeOnCompletion { request.changed.close() }
            try {
                // Cancellation can start between the initial job check and publishing this request.
                if (report.stopping) return@coroutineScope false
                channels.forEach { it.channel.pause() }
                while (!root.settled(request) || channels.any { !it.cleanupIdle }) {
                    val change = request.changed.receiveCatching()
                    change.exceptionOrNull()?.let { throw it }
                    if (change.isClosed) return@coroutineScope false
                }
                if (request.parked.isEmpty()) return@coroutineScope false
                channels.forEach { it.checkReservations() }
                coroutineContext.ensureActive()
                coroutineScope(block)
                true
            } finally {
                completion.dispose()
                channels.forEach { it.channel.resume() }
                report.pause.set(null)
                request.released.complete(Unit)
            }
        }

    /**
     * Samples the execution without waiting for completion. Live counters can briefly disagree
     * because nodes and channels are sampled separately. Once [ExecutionSnapshot.isFinal] is true,
     * subsequent calls return the same immutable snapshot.
     */
    public fun snapshot(): ExecutionSnapshot = if (result.isInitialized()) finalSnapshot else capture(isFinal = false)

    internal fun summary(): ExecutionSummary = if (result.isInitialized()) finalSnapshot.summary() else root.summary(topology, report)

    private fun capture(isFinal: Boolean): ExecutionSnapshot =
        ExecutionSnapshot(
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
public class ExecutionSnapshot internal constructor(
    public val id: UUID,
    public val topology: DagTopology,
    public val root: NodeSnapshot,
    public val channels: List<ChannelSnapshot>,
    /** First recorded execution failure. A fatal cleanup error can fail the run with only [cleanupFailures] populated. */
    public val firstFailure: Failure?,
    public val capturedAt: Instant,
    public val cleanupFailures: CleanupFailures,
    public val cleanup: CleanupStats,
    /** Only true for the settled outcome. A live sample can observe a terminal root while sampling children. */
    public val isFinal: Boolean,
) {
    /** Looks up a channel by [path] relative to the DAG root, for example `resolve/misses`. */
    public fun channel(path: String): ChannelSnapshot =
        channels.firstOrNull { it.path.format() == "${root.path}/$path" }
            ?: throw NoSuchElementException("No channel at ${root.path}/$path")
}

/**
 * [callbacks] counts completed `onCleanup` calls and [undelivered] counts completed `onUndelivered`
 * calls, including failures. [totalNanos] sums both and can exceed elapsed time when calls overlap.
 */
public class CleanupStats internal constructor(
    public val callbacks: Long,
    public val undelivered: Long,
    public val totalNanos: Long,
)

/** [count] includes all ordinary exceptions. [entries] holds the first ten, in recording order. */
public class CleanupFailures internal constructor(
    public val count: Long = 0,
    public val entries: List<Failure> = emptyList(),
    /** First cleanup [Error], excluded from [count] and [entries]. Channel cleanup defers propagation until the run ends. */
    public val fatal: Failure? = null,
) {
    public val first: Failure? get() = entries.firstOrNull()
    public val omitted: Long get() = count - entries.size
}

private const val CLEANUP_LIMIT = 10
private const val MESSAGE_LIMIT = 1024

// A custom message getter can itself throw. Diagnostics must not interrupt cleanup.
private fun Throwable.safeMessage(): String? = runCatching { message }.getOrNull()?.take(MESSAGE_LIMIT)

/** [path] identifies the failing operation's owner, including the worker when applicable. */
public class Failure internal constructor(
    public val path: StromPath,
    public val exceptionType: String,
    /** At most 1,024 characters, or null if absent or unreadable. May contain sensitive data. */
    public val message: String?,
    public val occurredAt: Instant,
)

internal class ExecutionReport {
    val id: UUID = UUID.randomUUID()
    val pause = AtomicReference<PauseRequest?>()

    @Volatile var stopping = false
        private set
    val firstFailure = AtomicReference<Failure?>(null)
    val cleanupFailures = AtomicReference(CleanupFailures())
    val callbacks = AtomicLong()
    val undelivered = AtomicLong()
    val cleanupNanos = AtomicLong()
    private val failures = mutableListOf<Throwable>()
    private val failedPaths = mutableSetOf<StromPath>()
    private val deferredErrors = mutableListOf<Error>()
    private var fatalCount = 0
    private lateinit var execution: Job

    fun signalPause() {
        val request = pause.get() ?: return
        request.changed.trySend(Unit)
    }

    @OptIn(InternalCoroutinesApi::class)
    suspend fun execute(root: Node): Unit =
        coroutineScope {
            execution = coroutineContext.job
            execution.invokeOnCompletion(onCancelling = true) { cause ->
                if (cause != null) {
                    stopping = true
                    pause.get()?.caller?.cancel()
                }
            }
            root.execute(this@ExecutionReport)
        }

    // A normal completion handler runs after children finish. Signal the rest of the graph
    // when this scope starts failing, before a child can wait for a sibling during cleanup.
    @OptIn(InternalCoroutinesApi::class)
    suspend fun runScope(
        path: StromPath,
        block: suspend CoroutineScope.() -> Unit,
    ) {
        val parent = currentCoroutineContext().job
        var reported: CancellationException? = null
        try {
            coroutineScope {
                coroutineContext.job.invokeOnCompletion(onCancelling = true) { cause ->
                    // A local timeout escapes as cancellation while the enclosing job is still active.
                    if (cause != null && (cause !is CancellationException || parent.isActive)) {
                        reported = record(path, cause)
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
            throw record(path, cause)
        }
    }

    fun recordCleanup(
        path: StromPath,
        cause: Throwable,
        deferFatal: Boolean = false,
    ) {
        fun summary() = Failure(path, cause.javaClass.name, cause.safeMessage(), Instant.now())
        if (cause is Error) {
            val fatal = if (cleanupFailures.get().fatal == null) summary() else null
            synchronized(this) {
                cleanupFailures.updateAndGet { if (it.fatal == null) CleanupFailures(it.count, it.entries, fatal) else it }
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
                } else {
                    it.entries
                }
                CleanupFailures(it.count + 1, entries, it.fatal)
            }
        }
    }

    fun record(
        path: StromPath,
        cause: Throwable,
    ): CancellationException {
        var failure = cause
        while (failure is DagExecutionException || failure is NodeExecutionException) {
            failure = failure.cause ?: break
        }
        val propagated = if (cause is CancellationException) {
            NodeExecutionException(if (path.last.type == NodeType.WORKER) checkNotNull(path.parent) else path, cause)
        } else {
            cause
        }
        val details = Failure(path, failure.javaClass.name, failure.safeMessage(), Instant.now())
        synchronized(this) {
            failures.add(propagated)
            failedPaths.add(path)
            firstFailure.compareAndSet(null, details)
        }
        execution.cancel()
        // Propagate cancellation up the tree. Rethrow the recorded failures once, after cleanup.
        return CancellationException("Node $path failed", propagated)
    }

    @Synchronized
    fun failed(path: StromPath): Boolean = failedPaths.any { it.startsWith(path) }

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

/** A worker or stage can finish its work but still become CANCELLED if a sibling fails during cleanup. */
public enum class Status { PENDING, RUNNING, COMPLETED, FAILED, CANCELLED }

/** DRAINING means producers have finished but items remain. CLOSED does not imply that cleanup has finished. */
public enum class ChannelStatus { OPEN, DRAINING, CLOSED, CANCELLED }

/** A node threw [CancellationException] while its parent was still active, for example on a local timeout. */
public class NodeExecutionException(
    public val path: StromPath,
    cause: CancellationException,
) : IllegalStateException("Node $path threw a cancellation exception while active", cause)

/** Work reported across one stage's workers. [total] is null until set and may be less than [current]. */
public data class Progress(
    val current: Long,
    val total: Long?,
)

/** A DAG has [children] and a stage has [workerSnapshots]. DAGs do not sum their children's transfer counts. */
public class NodeSnapshot internal constructor(
    public val path: StromPath,
    public val status: Status,
    public val startedAt: Instant?,
    public val finishedAt: Instant?,
    public val workers: Int,
    /** Workers still RUNNING, including those waiting on channels or performing cleanup. */
    public val activeWorkers: Int,
    /** Items taken with `next()` across all inputs and workers. A successful `hasNext()` alone does not count. */
    public val received: Long,
    /** Sends that returned successfully across all outputs and workers, even if the item was later discarded. */
    public val emitted: Long,
    public val children: List<NodeSnapshot>,
    /** Latest channel transfer in this stage or its descendants. Reporting [progress] does not change it. */
    public val lastProgressAt: Instant?,
    public val workerSnapshots: List<WorkerSnapshot>,
    /** Messages taken by this stage across all workers, keyed by full input channel path. */
    public val receivedByChannel: Map<StromPath, Long>,
    /** Successful sends by this stage across all workers, keyed by full output channel path. */
    public val emittedByChannel: Map<StromPath, Long>,
    /** Last reported values across all workers, or null for DAGs and stages that never reported. */
    public val progress: Progress?,
) {
    /** Looks up one immediate child by [name]. Chain calls for nested stages: `child("resolve").child("fetch")`. */
    public fun child(name: String): NodeSnapshot =
        children.firstOrNull { it.path.last.name == name }
            ?: throw NoSuchElementException("No stage or DAG at $path/$name")
}

/** Time by actual buffer occupancy, from DAG channel startup until drained or cancelled. */
public class BufferTiming internal constructor(
    public val emptyNanos: Long,
    public val partialNanos: Long,
    public val fullNanos: Long,
)

/** A successful send can still be discarded, so `sent - received` need not equal the queue depth. */
public class ChannelSnapshot internal constructor(
    public val path: StromPath,
    public val capacity: Int,
    public val producers: List<StromPath>,
    public val consumers: List<StromPath>,
    public val sent: Long,
    public val received: Long,
    public val pendingSends: Int,
    public val pendingReceives: Int,
    public val status: ChannelStatus,
    /** Items registered for sending until taken by `next()` or discarded. Includes blocked sends and can exceed capacity. */
    public val outstanding: Long,
    public val lastSentAt: Instant?,
    public val lastReceivedAt: Instant?,
    /** Discarded items queued for or currently running `onUndelivered`. */
    public val pendingCleanup: Long,
    /** Rendezvous channels have no buffer. */
    public val bufferTiming: BufferTiming?,
) {
    /** Estimated buffer occupancy excluding pending sends. Concurrent transfers and iterator reservations can skew it. */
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
    parent: StromPath? = null,
) {
    init {
        require(name.isNotBlank() && '/' !in name) { "Invalid node name: $name" }
    }

    val path = StromPath(parent, PathSegment(if (workers == 0) NodeType.DAG else NodeType.STAGE, name))
    val workerPaths = List(workers) { StromPath(path, PathSegment(NodeType.WORKER, (it + 1).toString())) }
    val children = mutableListOf<NodePlan>()
    val resources = mutableListOf<Resource<*>>()
    val localChannels = mutableListOf<Connection<*>>()

    // Declaration order assigns each port its index in the execution's counter array.
    val inputs = linkedSetOf<Connection<*>>()
    val outputs = linkedSetOf<Connection<*>>()
    var operation: Stage? = null
    private var wiring = true

    fun finishWiring() {
        wiring = false
    }

    fun checkWiring() = check(wiring) { "Wiring has finished for $path" }

    fun <T> resource(create: suspend CleanupScope.() -> T): Resource<T> {
        checkWiring()
        return Resource(path, create).also { resources.add(it) }
    }

    fun add(
        name: String,
        workers: Int,
        dispatcher: CoroutineDispatcher?,
    ): NodePlan {
        require(children.none { it.name == name }) { "Duplicate node: $path/$name" }
        return NodePlan(name, dispatcher, workers, path).also { children.add(it) }
    }
}

internal class Node(
    val plan: NodePlan,
    private val queues: List<Queue<*>>,
) {
    val path = plan.path
    private val children = plan.children.map { Node(it, queues) }
    private val localChannels = plan.localChannels.map { queues[it.index] }
    val received = AtomicLongArray(plan.inputs.size)
    val emitted = AtomicLongArray(plan.outputs.size)
    val lastProgressAt = AtomicReference<Instant?>()
    private val stageProgress = if (plan.operation != null) StageProgress() else null
    private val invocations = plan.workerPaths.map { Worker(this, it) }

    @Volatile private var status = Status.PENDING

    @Volatile private var startedAt: Instant? = null

    @Volatile private var finishedAt: Instant? = null

    fun summary(
        topology: DagTopology,
        report: ExecutionReport,
    ) = ExecutionSummary(
        report.id,
        topology,
        status,
        startedAt,
        finishedAt,
        report.cleanupFailures.get(),
        Instant.now(),
        isFinal = false,
    )

    fun executionContext(report: ExecutionReport) = CoroutineName("${report.id}/$path") + (plan.dispatcher ?: EmptyCoroutineContext)

    // A validated connection's index always addresses its own queue in this execution.
    @Suppress("UNCHECKED_CAST")
    fun <T> queue(connection: Connection<T>): Queue<T> = queues[connection.index] as Queue<T>

    // If the last worker or child finished, the node is still responsible for cleanup
    // and closing its outputs. Wait for the node itself in that case.
    fun settled(request: PauseRequest): Boolean {
        if (status == Status.COMPLETED) return finishedAt != null
        if (plan.operation != null) {
            return invocations.any { it in request.parked } &&
                invocations.all { it in request.parked || it.completed }
        }
        return children.all { it.settled(request) } && children.any { it.status != Status.COMPLETED }
    }

    suspend fun execute(
        report: ExecutionReport,
        parent: DagScope? = null,
    ) {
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
            status = if (failure is CancellationException && !report.failed(path)) Status.CANCELLED else Status.FAILED
            // Queue validation can fail after all workers have returned.
            if (failure !is CancellationException && plan.operation != null) throw report.record(path, failure)
            throw failure
        } finally {
            finishedAt = Instant.now()
            report.signalPause()
        }
    }

    private suspend fun executeDag(
        dag: DagScope,
        report: ExecutionReport,
    ) {
        try {
            coroutineScope {
                try {
                    if (plan.resources.isNotEmpty()) {
                        report.runScope(path) { dag.initializeResources(plan.resources) }
                    }
                    localChannels.forEach { it.startCleanup(this, dag) }
                    coroutineScope {
                        children
                            .map { child ->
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
            dag.cleanup(path, report)
        }
    }

    private suspend fun executeStage(
        stage: Stage,
        scope: StageScope,
        report: ExecutionReport,
    ) {
        try {
            report.runScope(path) {
                scope.initializeResources(plan.resources)
                val work = scope.initialize(stage)
                invocations
                    .map { worker ->
                        async(worker + CoroutineName("${report.id}/${worker.path}")) {
                            worker.execute(work, report, scope)
                        }
                    }.awaitAll()
            }
        } finally {
            scope.cleanup(path, report)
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

    private fun counts(
        ports: Set<Connection<*>>,
        counters: AtomicLongArray,
    ): Map<StromPath, Long> =
        buildMap(ports.size) {
            ports.forEachIndexed { index, channel -> put(channel.path, counters.get(index)) }
        }

    fun snapshot(): NodeSnapshot {
        val nested = buildList(children.size) { children.mapTo(this) { it.snapshot() } }
        val snapshots = buildList(invocations.size) { invocations.mapTo(this) { it.snapshot() } }
        val lastTransfer = if (nested.isEmpty()) lastProgressAt.get() else nested.mapNotNull { it.lastProgressAt }.maxOrNull()
        val inputs = counts(plan.inputs, received)
        val outputs = counts(plan.outputs, emitted)
        return NodeSnapshot(
            path,
            status,
            startedAt,
            finishedAt,
            plan.workers,
            snapshots.count { it.status == Status.RUNNING },
            inputs.values.sum(),
            outputs.values.sum(),
            nested,
            lastTransfer,
            snapshots,
            inputs,
            outputs,
            stageProgress?.snapshot(),
        )
    }
}
