package strom

import java.util.UUID

/** Immutable wiring shared by every run. Contains no factories, resources or worker code. */
public class DagTopology internal constructor(
    plan: NodePlan,
    connections: List<Connection<*>>,
) {
    /** Identifies this declaration, even when several blueprints have the same name. */
    public val id: UUID = UUID.randomUUID()
    public val name: String = plan.name
    public val root: NodeTopology = NodeTopology(plan)
    public val channels: List<ChannelTopology> = java.util.List.copyOf(connections.map(::ChannelTopology))

    /** Generate stable node IDs independently of labels. A stage and channel can share a name. */
    public fun toMermaid(): String =
        buildString {
            appendLine("flowchart TD")
            val stages = mutableMapOf<StromPath, String>()
            val local = channels.withIndex().groupBy { it.value.path.parent }
            var groups = 0

            fun draw(
                node: NodeTopology,
                indent: String,
            ) {
                val label = mermaidLabel(node.name)
                if (node.workers > 0) {
                    val key = "s${stages.size}"
                    stages[node.path] = key
                    appendLine("$indent$key[\"$label · workers=${node.workers}\"]")
                    return
                }
                val nested = node !== root
                if (nested) appendLine("${indent}subgraph g${groups++} [\"$label\"]")
                val inner = if (nested) "$indent  " else indent
                node.children.forEach { draw(it, inner) }
                for ((index, channel) in local[node.path].orEmpty()) {
                    val name = mermaidLabel(channel.path.last.name)
                    appendLine("${inner}c$index([\"$name · capacity=${channel.capacity}\"])")
                }
                if (nested) appendLine("${indent}end")
            }
            draw(root, "  ")
            channels.forEachIndexed { index, channel ->
                channel.producers.forEach { appendLine("  ${stages.getValue(it)} --> c$index") }
                channel.consumers.forEach { appendLine("  c$index --> ${stages.getValue(it)}") }
            }
        }.trimEnd()
}

/** A DAG has zero workers and contains children. A stage has one or more workers. */
public class NodeTopology internal constructor(
    plan: NodePlan,
) {
    public val name: String = plan.name
    public val path: StromPath = plan.path
    public val workers: Int = plan.workers
    public val children: List<NodeTopology> = java.util.List.copyOf(plan.children.map(::NodeTopology))
}

/** Producers and consumers are full stage paths, including the root DAG name. */
public class ChannelTopology internal constructor(
    channel: Connection<*>,
) {
    public val path: StromPath = channel.path
    public val capacity: Int = channel.capacity
    public val producers: List<StromPath> = java.util.List.copyOf(channel.producers.map { it.path })
    public val consumers: List<StromPath> = java.util.List.copyOf(channel.consumers.map { it.path })
}

// Quoted labels still recognize HTML, Markdown, entities and diagram directives.
private fun mermaidLabel(name: String): String =
    buildString {
        for (char in name) {
            when {
                char.isISOControl() -> append(' ')
                char in "\"#&<>`%\\" -> append("#${char.code};")
                else -> append(char)
            }
        }
    }
