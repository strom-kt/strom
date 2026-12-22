package strom

import java.time.Duration
import java.time.Instant
import kotlin.time.Duration.Companion.milliseconds

/** Returns a multiline diagnostic summary without logging or modifying the snapshot. */
public fun ExecutionSnapshot.format(): String = buildString {
    fun elapsed(start: Instant, end: Instant = capturedAt): String =
        Duration.between(start, end).toMillis().coerceAtLeast(0).milliseconds.toString()

    append("${root.path}  ${root.status}")
    root.startedAt?.let { append("  ${elapsed(it, root.finishedAt ?: capturedAt)}") }
    append("\nExecution: $id")

    fun stages(parent: NodeSnapshot, indent: String) {
        val width = parent.children.maxOfOrNull { it.path.substringAfterLast('/').length } ?: return
        for (stage in parent.children) {
            val name = stage.path.substringAfterLast('/').padEnd(width)
            append("\n$indent$name  ${stage.status}")
            if (stage.workers == 0) {
                stages(stage, "$indent  ")
                continue
            }
            append("  workers=")
            if (stage.status == Status.RUNNING) append("${stage.activeWorkers}/")
            append("${stage.workers}  received=${stage.received}  emitted=${stage.emitted}")
            for (worker in stage.workerSnapshots) {
                if (worker.status != Status.RUNNING) continue
                append("\n$indent  ${worker.path.substringAfterLast('/')}")
                (worker.lastProgressAt ?: worker.startedAt)?.let { append("  no progress for ${elapsed(it)}") }
                for (pending in worker.pendingOperations) {
                    append("  ${pending.operation} ${pending.channelPath} for ${elapsed(pending.since)}")
                }
            }
        }
    }

    if (root.children.isNotEmpty()) {
        append("\n\nStages")
        stages(root, "  ")
    }
    if (channels.isNotEmpty()) {
        append("\n\nChannels")
        val width = channels.maxOf { it.path.substringAfter('/').length }
        for (channel in channels) {
            val name = channel.path.substringAfter('/').padEnd(width)
            append("\n  $name  ${channel.status}  capacity=${channel.capacity}")
            append("  sent=${channel.sent}  received=${channel.received}")
            if (channel.status == ChannelStatus.OPEN || channel.status == ChannelStatus.DRAINING) {
                append("  depth≈${channel.estimatedDepth}  pendingSends=${channel.pendingSends}")
                append("  pendingReceives=${channel.pendingReceives}")
            }
        }
    }

    fun failure(title: String, path: String, type: String, message: String?) {
        append("\n\n$title\n  $path  $type")
        if (message != null) append(": ").append(message.lineSequence().joinToString("\n    "))
    }
    firstFailure?.let { failure("First failure", it.path, it.exceptionType, it.message) }
    cleanupFailures.first?.let {
        failure("Cleanup failures: ${cleanupFailures.count} (first)", it.channelPath, it.exceptionType, it.message)
    }
    cleanupFailures.fatal?.let { failure("Fatal cleanup error", it.channelPath, it.exceptionType, it.message) }
}
