package strom

import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope

fun interface Stage {
    suspend fun run()
}

fun dag(name: String, build: DagBuilder.() -> Unit) = Dag(name, build)

class Dag internal constructor(val name: String, private val build: DagBuilder.() -> Unit) {
    /** Each start builds a fresh graph. The caller chooses the supervision boundary. */
    fun start(scope: CoroutineScope): DagExecution {
        val root = Node(name)
        val channels = mutableListOf<Connection<*>>()
        DagBuilder(root, channels).apply(build)
        validate(channels)

        val report = ExecutionReport()
        val job = scope.async(CoroutineName("${report.id}/$name")) { root.execute(report) }
        job.invokeOnCompletion { cause ->
            if (cause != null) {
                root.cancelPending()
                channels.forEach { it.cancel() }
            }
        }
        return DagExecution(root, channels, job, report)
    }

    suspend fun run() = coroutineScope { start(this).await() }
}

@DslMarker
annotation class StromDsl

@StromDsl
class DagBuilder internal constructor(
    private val parent: Node,
    private val channels: MutableList<Connection<*>>,
) {
    /** onUndelivered runs synchronously in an arbitrary context. It must not block or throw. */
    fun <T> channel(
        name: String,
        capacity: Int = 64,
        onUndelivered: ((T) -> Unit)? = null,
    ): Connection<T> {
        require(name.isNotBlank() && '/' !in name)
        require(capacity in 0 until Int.MAX_VALUE) { "Expected a bounded capacity for $name" }
        val path = parent.path + "/" + name
        require(channels.none { it.path == path }) { "Duplicate channel: $path" }
        return Connection(path, capacity, onUndelivered).also { channels.add(it) }
    }

    /** Called once per execution. All workers share the returned stage. */
    fun stage(name: String, workers: Int = 1, factory: StageBuilder.() -> Stage) {
        require(workers > 0) { "Stage $name needs at least one worker" }
        val node = parent.add(name, workers)
        node.operation = StageBuilder(node, channels).factory()
    }

    /** A nested DAG runs as part of its parent and shares its failure boundary. */
    fun dag(name: String, build: DagBuilder.() -> Unit) {
        DagBuilder(parent.add(name, 0), channels).apply(build)
    }
}

@StromDsl
class StageBuilder internal constructor(
    private val node: Node,
    private val channels: List<Connection<*>>,
) {
    fun <T> from(channel: Connection<T>): Input<T> {
        checkPort(channel)
        channel.consumers.add(node)
        node.inputs.add(channel)
        return channel.input(node)
    }

    fun <T> to(channel: Connection<T>): Output<T> {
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
