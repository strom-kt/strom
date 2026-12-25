package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope

/** Execution inherits the caller's dispatcher unless [dispatcher] is set. Wiring stays synchronous. */
public fun dag(
    name: String,
    dispatcher: CoroutineDispatcher? = null,
    build: DagBuilder.() -> Unit,
): Dag = Dag(name, dispatcher, build)

public class Dag internal constructor(
    public val name: String,
    private val dispatcher: CoroutineDispatcher?,
    private val build: DagBuilder.() -> Unit,
) {
    /** Each start builds a fresh graph. The caller chooses the supervision boundary. */
    public fun start(scope: CoroutineScope, registry: ExecutionRegistry? = null): DagExecution {
        val root = Node(name, dispatcher)
        val channels = mutableListOf<Connection<*>>()
        val report = ExecutionReport()
        val wiring = WiringState()
        DagBuilder(root, channels, report, wiring).wire(build)
        wiring.failure?.let { throw it }
        validate(channels)

        var started = false
        val notified = if (registry != null) CompletableDeferred<Unit>() else null
        lateinit var execution: DagExecution
        fun publish() {
            try {
                registry?.complete(execution.finalSnapshot)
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
                publish()
                if (primary is CancellationException || primary is Error) throw primary
                throw DagExecutionException(execution.finalSnapshot, primary)
            }
            execution.finalSnapshot
        }
        execution = DagExecution(root, channels, job, report, notified)
        registry?.register(execution)
        job.invokeOnCompletion {
            if (!started) root.cancelPending()
            // On success, commit the job outcome before publishing the final snapshot.
            if (notified != null && !notified.isCompleted) publish()
        }
        job.start()
        return execution
    }

    /** Waits for the final snapshot. Execution failures carry it in [DagExecutionException.snapshot]. */
    public suspend fun run(registry: ExecutionRegistry? = null): ExecutionSnapshot =
        coroutineScope { start(this, registry).await() }
}

@DslMarker
public annotation class StromDsl

// Nested builders share this state for one start. Catching an exception cannot undo registration.
internal class WiringState {
    var failure: IllegalStateException? = null
        private set

    fun <T> declare(kind: String, parent: Node, name: String, block: () -> T): T {
        try {
            return block()
        } catch (cause: Throwable) {
            if (failure == null) {
                failure = IllegalStateException("Cannot execute graph: failed to declare $kind ${parent.path}/$name", cause)
            }
            throw cause
        }
    }
}

/** Wire a DAG per execution. Registered cleanup runs after its children and local queues finish. */
@StromDsl
public class DagBuilder internal constructor(
    private val parent: Node,
    private val channels: MutableList<Connection<*>>,
    private val report: ExecutionReport,
    private val state: WiringState,
) : CleanupScope() {
    private var wiring = false

    internal fun wire(build: DagBuilder.() -> Unit) {
        parent.dagScope = this
        wiring = true
        try {
            build()
        } finally {
            wiring = false
        }
    }

    private fun checkWiring() {
        check(wiring) { "Wiring has finished for ${parent.path}" }
    }

    /**
     * Only stages in this DAG or its descendants can connect to this channel.
     * Full channels suspend senders. For discarded items, up to [cleanupWorkers] callbacks
     * run concurrently before the owning DAG cleans up. [onUndelivered] may suspend.
     * Use [CleanupContext.attempt] for each independent release within a discarded batch.
     * Repeatedly cancelling sends or receives can build a cleanup backlog independent of [capacity].
     */
    public fun <T> channel(
        name: String,
        capacity: Int = 64,
        cleanupWorkers: Int = 1,
        onUndelivered: (suspend CleanupContext.(T) -> Unit)? = null,
    ): Connection<T> = state.declare("channel", parent, name) {
        checkWiring()
        require(name.isNotBlank() && '/' !in name) {
            "Invalid channel name '$name' in ${parent.path}: expected a nonblank name without '/'"
        }
        require(capacity in 0 until Int.MAX_VALUE) { "Expected a bounded capacity for $name" }
        require(cleanupWorkers > 0) { "Channel $name needs at least one cleanup worker" }
        val path = parent.path + "/" + name
        require(cleanupWorkers == 1 || onUndelivered != null) {
            "Channel $path requires an onUndelivered callback for cleanupWorkers > 1"
        }
        require(channels.none { it.path == path }) { "Duplicate channel: $path" }
        val cleanupPath = "${parent.cleanupPath}/channel:$name"
        Connection(path, cleanupPath, capacity, cleanupWorkers, onUndelivered, report).also {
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
    ): Unit = state.declare("stage", parent, name) {
        checkWiring()
        require(workers > 0) { "Stage $name needs at least one worker" }
        val node = parent.add(name, workers, dispatcher)
        node.operation = StageBuilder(node, channels).wire(factory)
    }

    /** A nested DAG can override its parent's dispatcher while sharing its failure boundary. */
    public fun dag(name: String, dispatcher: CoroutineDispatcher? = null, build: DagBuilder.() -> Unit): Unit =
        state.declare("DAG", parent, name) {
            checkWiring()
            DagBuilder(parent.add(name, 0, dispatcher), channels, report, state).wire(build)
        }
}

@StromDsl
public class StageBuilder internal constructor(
    private val node: Node,
    private val channels: List<Connection<*>>,
) {
    private val definition = WorkDefinition<Stage>(node.path)

    internal fun wire(factory: StageBuilder.() -> Stage): Stage = definition.verify(factory())

    /** Returns a stage whose block runs once per worker after graph validation. */
    public fun work(block: suspend WorkerScope.() -> Unit): Stage = definition.define(Stage { work(block) })

    public fun <T> from(channel: Connection<T>): Input<T> {
        checkPort(channel)
        require(node.inputs.add(channel)) { "Stage ${node.path} already declares an input from ${channel.path}" }
        channel.consumers.add(node)
        return channel.input(node)
    }

    public fun <T> to(channel: Connection<T>): Output<T> {
        checkPort(channel)
        require(node.outputs.add(channel)) { "Stage ${node.path} already declares an output to ${channel.path}" }
        channel.producers.add(node)
        return channel.output(node)
    }

    private fun checkPort(channel: Connection<*>) {
        check(node.operation == null) { "Declare ports before running ${node.path}" }
        require(channel in channels) { "Foreign channel: ${channel.path}" }
        val owner = channel.path.substringBeforeLast('/')
        require(node.path.startsWith("$owner/")) {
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
    val visiting = linkedMapOf<Node, Connection<*>>()
    val visited = mutableSetOf<Node>()
    fun visit(node: Node) {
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
