package strom.micrometer

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import strom.ChannelStatus
import strom.ExecutionSnapshot
import strom.Operation
import strom.Status
import java.time.Duration
import java.time.Instant

internal class LiveGauges(
    private val meters: MeterRegistry,
) {
    private data class Key(
        val name: String,
        val tags: Tags,
    )

    private val registered = mutableMapOf<Key, Gauge>()

    @Volatile private var values: Map<Key, Double> = emptyMap()

    fun update(live: List<ExecutionSnapshot>) {
        val next = mutableMapOf<Key, Double>()

        fun sum(
            name: String,
            tags: Tags,
            count: Number,
        ) {
            next.merge(Key(name, tags), count.toDouble(), Double::plus)
        }

        for (snapshot in live) {
            val root = snapshot.root
            val dag = Tags.of("dag", root.path.format())

            fun age(
                name: String,
                tags: Tags,
                since: Instant?,
            ) {
                val seconds = since?.let { Duration.between(it, snapshot.capturedAt).toMillis().coerceAtLeast(0) / 1000.0 }
                next.merge(Key(name, tags), seconds ?: 0.0, ::maxOf)
            }

            sum("strom.execution.running", dag, 1)
            age("strom.execution.progress.age.max", dag, root.lastProgressAt ?: root.startedAt)
            root.forEachStage { stage ->
                val tags = dag.and("stage", stage.path.relativeName())
                sum("strom.stage.instances", tags, if (stage.status == Status.RUNNING) 1 else 0)
                sum("strom.stage.workers.active", tags, stage.activeWorkers)
                for (worker in stage.workerSnapshots) {
                    if (worker.status != Status.RUNNING) continue
                    age("strom.stage.worker.progress.age.max", tags, worker.lastProgressAt ?: worker.startedAt)
                    for (pending in worker.pendingOperations) {
                        val channel = dag.and("channel", pending.channelPath.relativeName())
                        val direction = if (pending.operation == Operation.SEND) "send" else "receive"
                        age("strom.channel.$direction.age.max", channel, pending.since)
                    }
                }
            }
            for (channel in snapshot.channels) {
                val tags = dag.and("channel", channel.path.relativeName())
                sum("strom.channel.pending.sends", tags, channel.pendingSends)
                sum("strom.channel.pending.receives", tags, channel.pendingReceives)
                sum("strom.channel.pending.cleanup", tags, channel.pendingCleanup)
                if (channel.capacity == 0) continue
                val depth = channel.estimatedDepth
                sum("strom.channel.depth", tags, depth)
                val open = channel.status == ChannelStatus.OPEN || channel.status == ChannelStatus.DRAINING
                sum("strom.channel.full", tags, if (open && depth == channel.capacity.toLong()) 1 else 0)
                sum("strom.channel.empty", tags, if (open && depth == 0L) 1 else 0)
            }
        }
        for (key in next.keys) {
            registered.getOrPut(key) {
                Gauge.builder(key.name, this) { it.values[key] ?: 0.0 }.tags(key.tags).register(meters)
            }
        }
        values = next
    }

    fun clear() {
        values = emptyMap()
        registered.values.forEach { meters.remove(it) }
        registered.clear()
    }
}
