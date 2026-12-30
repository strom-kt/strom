package strom

import java.time.Duration
import java.time.Instant
import kotlin.time.Duration.Companion.milliseconds

/** Returns a multiline diagnostic summary without logging or modifying the snapshot. */
public fun ExecutionSnapshot.format(): String =
    buildString {
        fun elapsed(
            start: Instant,
            end: Instant = capturedAt,
        ): String =
            Duration
                .between(start, end)
                .toMillis()
                .coerceAtLeast(0)
                .milliseconds
                .toString()

        append("${root.path}  ${root.status}")
        root.startedAt?.let { append("  ${elapsed(it, root.finishedAt ?: capturedAt)}") }
        append("\nExecution: $id")

        fun stages(
            parent: NodeSnapshot,
            indent: String,
        ) {
            val width = parent.children.maxOfOrNull { it.path.last.name.length } ?: return
            for (stage in parent.children) {
                val name = stage.path.last.name
                    .padEnd(width)
                append("\n$indent$name  ${stage.status}")
                if (stage.workers == 0) {
                    stages(stage, "$indent  ")
                    continue
                }
                append("  workers=")
                if (stage.status == Status.RUNNING) append("${stage.activeWorkers}/")
                append("${stage.workers}  received=${stage.received}  emitted=${stage.emitted}")
                stage.progress?.let { progress ->
                    append("  progress=${progress.current}")
                    progress.total?.let { append("/$it") }
                }
                for (worker in stage.workerSnapshots) {
                    if (worker.status != Status.RUNNING) continue
                    append("\n$indent  worker-${worker.path.last.name}")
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
            val width = channels.maxOf {
                it.path
                    .format()
                    .substringAfter('/')
                    .length
            }
            for (channel in channels) {
                val name = channel.path
                    .format()
                    .substringAfter('/')
                    .padEnd(width)
                append("\n  $name  ${channel.status}  capacity=${channel.capacity}")
                append("  sent=${channel.sent}  received=${channel.received}")
                if (channel.status == ChannelStatus.OPEN || channel.status == ChannelStatus.DRAINING) {
                    append("  depth≈${channel.estimatedDepth}  pendingSends=${channel.pendingSends}")
                    append("  pendingReceives=${channel.pendingReceives}")
                }
                if (channel.pendingCleanup > 0) append("  pendingCleanup=${channel.pendingCleanup}")
            }
        }

        fun failure(
            details: Failure,
            includeTypes: Boolean,
        ) {
            append("\n  ${details.path.format(includeTypes)}  ${details.exceptionType}")
            details.message?.let { append(": ").append(it.lineSequence().joinToString("\n    ")) }
        }
        firstFailure?.let {
            append("\n\nFirst failure")
            failure(it, includeTypes = false)
        }
        if (cleanupFailures.count > 0) {
            append("\n\nCleanup failures: ${cleanupFailures.count}")
            cleanupFailures.entries.forEach { failure(it, includeTypes = true) }
            if (cleanupFailures.omitted > 0) append("\n  ${cleanupFailures.omitted} more omitted")
        }
        cleanupFailures.fatal?.let {
            append("\n\nFatal cleanup error")
            failure(it, includeTypes = true)
        }
    }
