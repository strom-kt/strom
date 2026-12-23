package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope

public fun dag(name: String, build: DagBuilder.() -> Unit): Dag = Dag(name, build)

public class Dag internal constructor(public val name: String, private val build: DagBuilder.() -> Unit) {
    /** Each start builds a fresh graph. The caller chooses the supervision boundary. */
    public fun start(scope: CoroutineScope, registry: ExecutionRegistry? = null): DagExecution {
        val root = Node(name)
        val channels = mutableListOf<Connection<*>>()
        val report = ExecutionReport()
        DagBuilder(root, channels, report).apply(build)
        validate(channels)

        fun abort() {
            root.cancelPending()
            for (channel in channels) {
                try {
                    channel.cancel()
                } catch (failure: Exception) {
                    report.recordCleanup(channel.path, failure)
                }
            }
        }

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

        val job = scope.async(CoroutineName("${report.id}/$name"), start = CoroutineStart.LAZY) {
            started = true
            val primary = try {
                report.execute(root)
                null
            } catch (failure: Throwable) {
                abort()
                // A concurrent failure can reach the parent before the first worker signals it.
                report.firstFailure.get()?.cause ?: failure
            }
            val fatal = report.fatalCleanup.get()
            if (fatal != null || (primary != null && primary !is CancellationException)) root.markFailed()
            // Publish before the failed child cancels its parent, even if nobody awaits it.
            if (primary != null || fatal != null) publish()
            if (fatal != null) {
                if (primary == null || primary is CancellationException) throw fatal
                primary.addSuppressed(fatal)
            }
            if (primary != null) {
                if (primary is CancellationException || primary is Error) throw primary
                throw DagExecutionException(execution.finalSnapshot, primary)
            }
            execution.finalSnapshot
        }
        execution = DagExecution(root, channels, job, report, notified)
        registry?.register(execution)
        job.invokeOnCompletion {
            if (!started) abort()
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

@StromDsl
public class DagBuilder internal constructor(
    private val parent: Node,
    private val channels: MutableList<Connection<*>>,
    private val report: ExecutionReport,
) {
    /** onUndelivered runs synchronously in an arbitrary context. It must not block or throw. */
    public fun <T> channel(
        name: String,
        capacity: Int = 64,
        onUndelivered: ((T) -> Unit)? = null,
    ): Connection<T> {
        require(name.isNotBlank() && '/' !in name) {
            "Invalid channel name '$name' in ${parent.path}: expected a nonblank name without '/'"
        }
        require(capacity in 0 until Int.MAX_VALUE) { "Expected a bounded capacity for $name" }
        val path = parent.path + "/" + name
        require(channels.none { it.path == path }) { "Duplicate channel: $path" }
        return Connection(path, capacity, onUndelivered, report).also { channels.add(it) }
    }

    /** Wire ports synchronously. The returned [Stage] initializes only after graph validation. */
    public fun stage(name: String, workers: Int = 1, factory: StageBuilder.() -> Stage) {
        require(workers > 0) { "Stage $name needs at least one worker" }
        val node = parent.add(name, workers)
        node.operation = StageBuilder(node, channels).factory()
    }

    /** A nested DAG runs as part of its parent and shares its failure boundary. */
    public fun dag(name: String, build: DagBuilder.() -> Unit) {
        DagBuilder(parent.add(name, 0), channels, report).apply(build)
    }
}

@StromDsl
public class StageBuilder internal constructor(
    private val node: Node,
    private val channels: List<Connection<*>>,
) {
    /** Returns a stage whose block runs once per worker after graph validation. */
    public fun work(block: suspend WorkerScope.() -> Unit): Stage = Stage { work(block) }

    public fun <T> from(channel: Connection<T>): Input<T> {
        checkPort(channel)
        channel.consumers.add(node)
        node.inputs.add(channel)
        return channel.input(node)
    }

    public fun <T> to(channel: Connection<T>): Output<T> {
        checkPort(channel)
        channel.producers.add(node)
        node.outputs.add(channel)
        return channel.output(node)
    }

    private fun checkPort(channel: Connection<*>) {
        check(node.operation == null) { "Declare ports before running ${node.path}" }
        require(channel in channels) { "Foreign channel: ${channel.path}" }
    }
}

private fun validate(channels: List<Connection<*>>) {
    for (channel in channels) {
        require(channel.producers.isNotEmpty()) { "No producer for ${channel.path}" }
        require(channel.consumers.isNotEmpty()) { "No consumer for ${channel.path}" }
    }

    val visiting = mutableSetOf<Node>()
    val visited = mutableSetOf<Node>()
    fun visit(node: Node) {
        if (node in visited) return
        require(visiting.add(node)) { "Cycle at ${node.path}" }
        node.outputs.forEach { it.consumers.forEach(::visit) }
        visiting.remove(node)
        visited.add(node)
    }
    channels.forEach { it.producers.forEach(::visit) }
}
