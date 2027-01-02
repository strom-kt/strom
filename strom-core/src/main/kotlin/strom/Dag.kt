package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import java.util.UUID

/** Declare and validate the topology once. Execution inherits the caller's dispatcher unless overridden. */
public fun dag(
    name: String,
    dispatcher: CoroutineDispatcher? = null,
    build: DagBuilder.() -> Unit,
): Dag {
    val root = NodePlan(name, dispatcher)
    val state = WiringState()
    DagBuilder(root, state).wire(build)
    state.failure?.let { throw it }
    validate(state.channels)
    return Dag(root, state.channels.toList())
}

/**
 * A validated blueprint that can run concurrently. Each execution creates fresh queues and workers
 * and runs the resource initializers again. Objects captured from outside the DSL are shared.
 */
public class Dag internal constructor(
    private val plan: NodePlan,
    private val connections: List<Connection<*>>,
) {
    public val topology: DagTopology = DagTopology(plan, connections)
    public val id: UUID get() = topology.id
    public val name: String get() = topology.name

    /** Mermaid flowchart source, without Markdown fences. */
    public fun toMermaid(): String = topology.toMermaid()

    /** Show the declared stages and channel routes without initializing resources. */
    public fun format(): String =
        buildString {
            fun appendNode(
                node: NodeTopology,
                indent: String,
            ) {
                if (node.workers == 0) {
                    appendLine("${indent}dag ${node.name}")
                    node.children.forEach { appendNode(it, "$indent  ") }
                } else {
                    appendLine("${indent}stage ${node.name} (workers=${node.workers})")
                }
            }
            appendNode(topology.root, "")
            for (channel in topology.channels) {
                val sources = channel.producers.joinToString()
                val targets = channel.consumers.joinToString()
                appendLine("$sources → ${channel.path} (capacity=${channel.capacity}) → $targets")
            }
        }.trimEnd()

    /**
     * Starts a child of [scope]. Cancelling the scope cancels the execution. A failure can cancel
     * a non-supervising scope even if nobody calls [DagExecution.await]. Use [run] instead if
     * you only need the final result.
     */
    public fun start(
        scope: CoroutineScope,
        registry: ExecutionRegistry? = null,
    ): DagExecution {
        val report = ExecutionReport()
        val channels = connections.map { Queue(it, report) }
        val root = Node(plan, channels)

        var started = false
        val notified = if (registry != null) CompletableDeferred<Unit>() else null
        lateinit var execution: DagExecution

        fun publish(snapshot: ExecutionSnapshot) {
            try {
                registry?.complete(snapshot)
            } finally {
                notified?.complete(Unit)
            }
        }

        // A separate run inherits the caller's job, but not its worker's ports.
        val executionScope = CoroutineScope(scope.coroutineContext.minusKey(Worker))
        val job = executionScope.async(root.executionContext(report), start = CoroutineStart.LAZY) {
            started = true
            val boundary = try {
                report.execute(root)
                null
            } catch (failure: Throwable) {
                root.cancelPending()
                failure
            }
            val primary = report.outcome(boundary)
            if (primary != null) {
                if (primary !is CancellationException) root.markFailed()
                // Publish before the failed child cancels its parent, even if nobody awaits it.
                publish(execution.finalSnapshot)
                if (primary is CancellationException || primary is Error) throw primary
                throw DagExecutionException(execution.finalSnapshot, primary)
            }
            execution.finalSnapshot
        }
        execution = DagExecution(topology, root, channels, job, report, notified)
        registry?.register(execution)
        job.invokeOnCompletion {
            if (!started) root.cancelPending()
            val snapshot = execution.finalSnapshot
            // On success, commit the job outcome before publishing the final snapshot.
            if (notified != null && !notified.isCompleted) publish(snapshot)
        }
        job.start()
        return execution
    }

    /**
     * Runs in the caller's coroutine scope and returns the final snapshot after cleanup.
     * Caller cancellation and a primary JVM [Error] propagate without wrapping.
     * @throws DagExecutionException on ordinary execution failure, with the final snapshot and cause.
     */
    public suspend fun run(registry: ExecutionRegistry? = null): ExecutionSnapshot = coroutineScope { start(this, registry).await() }
}

@DslMarker
public annotation class StromDsl

// Nested builders share one declaration. Catching an exception cannot undo registration.
internal class WiringState {
    val channels = mutableListOf<Connection<*>>()
    var failure: IllegalStateException? = null
        private set

    fun <T> declare(
        kind: String,
        parent: NodePlan,
        name: String,
        block: () -> T,
    ): T {
        try {
            return block()
        } catch (cause: Throwable) {
            if (failure == null) {
                failure = IllegalStateException("Cannot build graph: failed to declare $kind ${parent.path}/$name", cause)
            }
            throw cause
        }
    }
}

/** Declare topology once. Only resource initializers and stage bodies run on each execution. */
@StromDsl
public class DagBuilder internal constructor(
    private val parent: NodePlan,
    private val state: WiringState,
) {
    internal fun wire(build: DagBuilder.() -> Unit) {
        try {
            build()
        } finally {
            parent.finishWiring()
        }
    }

    /** Initialize once per execution, before child DAGs and stages start. */
    public fun <T> resource(create: suspend CleanupScope.() -> T): Resource<T> = parent.resource(create)

    /**
     * Only stages in this DAG or its descendants can connect to this channel.
     * Full channels suspend senders. A capacity of zero requires a receiver for each send.
     * [DagExecution.withPaused] temporarily admits additional messages in memory while workers park.
     * The last producer closes the channel for sends; consumers can still drain it.
     * For discarded items, up to [cleanupWorkers] callbacks
     * run concurrently before the owning DAG cleans up. [onUndelivered] may suspend.
     * Use [CleanupContext.attempt] for each independent release within a discarded batch.
     * Repeatedly cancelling sends or receives can build a cleanup backlog independent of [capacity].
     */
    public fun <T> channel(
        name: String,
        capacity: Int = 64,
        cleanupWorkers: Int = 1,
        onUndelivered: (suspend CleanupContext.(T) -> Unit)? = null,
    ): Connection<T> =
        state.declare("channel", parent, name) {
            parent.checkWiring()
            require(name.isNotBlank() && '/' !in name) {
                "Invalid channel name '$name' in ${parent.path}: expected a nonblank name without '/'"
            }
            require(capacity in 0 until Int.MAX_VALUE) { "Expected a bounded capacity for $name" }
            require(cleanupWorkers > 0) { "Channel $name needs at least one cleanup worker" }
            val path = StromPath(parent.path, PathSegment(NodeType.CHANNEL, name))
            require(cleanupWorkers == 1 || onUndelivered != null) {
                "Channel $path requires an onUndelivered callback for cleanupWorkers > 1"
            }
            val channels = state.channels
            require(channels.none { it.path == path }) { "Duplicate channel: $path" }
            Connection(path, capacity, cleanupWorkers, onUndelivered, channels.size).also {
                channels.add(it)
                parent.localChannels.add(it)
            }
        }

    /**
     * Wire ports synchronously. After validation, initialization, work and cleanup run on
     * [dispatcher] or inherit the enclosing DAG's dispatcher.
     */
    public fun stage(
        name: String,
        workers: Int = 1,
        dispatcher: CoroutineDispatcher? = null,
        factory: StageBuilder.() -> Stage,
    ): Unit =
        state.declare("stage", parent, name) {
            parent.checkWiring()
            require(workers > 0) { "Stage $name needs at least one worker" }
            val node = parent.add(name, workers, dispatcher)
            try {
                node.operation = StageBuilder(node, state.channels).wire(factory)
            } finally {
                node.finishWiring()
            }
        }

    /** A nested DAG can override its parent's dispatcher while sharing its failure boundary. */
    public fun dag(
        name: String,
        dispatcher: CoroutineDispatcher? = null,
        build: DagBuilder.() -> Unit,
    ): Unit =
        state.declare("DAG", parent, name) {
            parent.checkWiring()
            DagBuilder(parent.add(name, 0, dispatcher), state).wire(build)
        }
}

@StromDsl
public class StageBuilder internal constructor(
    private val node: NodePlan,
    private val channels: List<Connection<*>>,
) {
    private val definition = WorkDefinition<Stage>(node.path)

    internal fun wire(factory: StageBuilder.() -> Stage): Stage = definition.verify(factory())

    /** Initialize once per execution, shared by all workers of this stage. */
    public fun <T> resource(create: suspend CleanupScope.() -> T): Resource<T> = node.resource(create)

    /** Returns a stage whose block runs once per worker after graph validation. */
    public fun work(block: suspend WorkerScope.() -> Unit): Stage {
        node.checkWiring()
        return definition.define(Stage { work(block) })
    }

    /** Declares an input for this stage's workers. All readers of [channel] compete for the same items. */
    public fun <T> from(channel: Connection<T>): Input<T> = from(channel, pausable = true)

    /** Set [pausable] to false to finish a group of reads before calling [WorkerScope.pauseIfRequested] yourself. */
    public fun <T> from(
        channel: Connection<T>,
        pausable: Boolean,
    ): Input<T> {
        checkPort(channel)
        require(node.inputs.add(channel)) { "Stage ${node.path} already declares an input from ${channel.path}" }
        channel.consumers.add(node)
        return channel.input(node, node.inputs.size - 1, pausable)
    }

    /** Declares an output for this stage's workers. Strom closes the channel automatically. */
    public fun <T> to(channel: Connection<T>): Output<T> {
        checkPort(channel)
        require(node.outputs.add(channel)) { "Stage ${node.path} already declares an output to ${channel.path}" }
        channel.producers.add(node)
        return channel.output(node, node.outputs.size - 1)
    }

    private fun checkPort(channel: Connection<*>) {
        node.checkWiring()
        require(channel in channels) { "Foreign channel: ${channel.path}" }
        require(node.path.startsWith(checkNotNull(channel.path.parent))) {
            "Stage ${node.path} cannot access channel ${channel.path}. Declare it in a common ancestor DAG."
        }
    }
}

private fun validate(channels: List<Connection<*>>) {
    for (channel in channels) {
        require(channel.producers.isNotEmpty()) { "No producer for ${channel.path}" }
        require(channel.consumers.isNotEmpty()) { "No consumer for ${channel.path}" }
    }

    // Each stage on the current path maps to the channel we followed out of it.
    val visiting = linkedMapOf<NodePlan, Connection<*>>()
    val visited = mutableSetOf<NodePlan>()

    fun visit(node: NodePlan) {
        if (node in visited) return
        require(node !in visiting) {
            val cycle = visiting.entries.dropWhile { it.key != node }
            cycle.joinToString(" → ", prefix = "Cycle detected: ", postfix = " → stage:${node.path}") { (stage, channel) ->
                "stage:${stage.path} → channel:${channel.path}"
            }
        }
        for (channel in node.outputs) {
            visiting[node] = channel
            channel.consumers.forEach(::visit)
        }
        visiting.remove(node)
        visited.add(node)
    }
    channels.forEach { it.producers.forEach(::visit) }
}
