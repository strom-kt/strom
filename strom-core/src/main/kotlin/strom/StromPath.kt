package strom

public enum class NodeType { DAG, STAGE, CHANNEL, WORKER }

/** Workers use their one-based number as [name]. */
public data class PathSegment(
    val type: NodeType,
    val name: String,
)

/** Immutable path from a root DAG. Equality includes each segment's type and name. */
public class StromPath internal constructor(
    public val parent: StromPath?,
    public val last: PathSegment,
) {
    public val segments: List<PathSegment> = buildList {
        if (parent != null) addAll(parent.segments)
        add(last)
    }

    private val text = segments.joinToString("/") { if (it.type == NodeType.WORKER) "worker-${it.name}" else it.name }

    /**
     * `export/fetch/worker-2`, or `dag:export/stage:fetch/worker:2` with [includeTypes].
     * A stage and channel can share a display name. Use the path itself as a map key.
     */
    public fun format(includeTypes: Boolean = false): String =
        if (includeTypes) {
            segments.joinToString("/") { "${it.type.name.lowercase()}:${it.name}" }
        } else {
            text
        }

    internal fun startsWith(path: StromPath): Boolean =
        segments.size >= path.segments.size &&
            path.segments.indices.all { segments[it] == path.segments[it] }

    override fun toString(): String = text

    override fun equals(other: Any?): Boolean = other is StromPath && segments == other.segments

    override fun hashCode(): Int = segments.hashCode()
}
