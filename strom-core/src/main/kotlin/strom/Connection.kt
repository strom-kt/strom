package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ChannelIterator
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

public fun interface Input<out T> {
    /**
     * Iterate inside the declaring stage's `work` block or its structured children.
     * `hasNext()` reserves an item; `next()` transfers ownership to the worker.
     * Use a separate iterator for each reader.
     */
    public operator fun iterator(): ChannelIterator<T>
}

public fun interface Output<in T> {
    /**
     * Calling a Strom output from its stage's worker transfers ownership of [value] to Strom,
     * even if the send is cancelled or fails. Use the channel's `onUndelivered` to release
     * discarded items. Calls outside the worker are rejected before ownership transfers.
     * @throws AbandonedChannelException if all consumers have already returned.
     */
    public suspend fun send(value: T)
}

/** The last consumer returned with unread items, or a producer tried to send after that consumer left. */
public class AbandonedChannelException(
    public val path: StromPath,
    message: String,
) : IllegalStateException(message)

/** A channel declaration. Each execution gets its own bounded queue. */
public class Connection<T> internal constructor(
    public val path: StromPath,
    public val capacity: Int,
    internal val cleanupWorkers: Int,
    internal val onUndelivered: (suspend CleanupContext.(T) -> Unit)?,
    internal val index: Int,
) {
    internal val producers = mutableSetOf<NodePlan>()
    internal val consumers = mutableSetOf<NodePlan>()

    private suspend fun requireWorker(node: NodePlan): Worker {
        val worker = currentCoroutineContext()[Worker]
        check(worker != null && worker.canUsePortsOf(node)) {
            "Channel $path can only be used inside work { ... } of stage ${node.path}"
        }
        return worker
    }

    internal fun output(
        node: NodePlan,
        port: Int,
    ) = Output<T> { value ->
        val worker = requireWorker(node)
        worker.stage.queue(this).send(worker, port, value)
    }

    internal fun input(
        node: NodePlan,
        port: Int,
        pausable: Boolean,
    ) = Input<T> {
        // iterator() is synchronous. Bind to the active execution on the first hasNext().
        object : ChannelIterator<T> {
            private var cursor: Queue<T>.Cursor? = null

            override suspend fun hasNext(): Boolean {
                val worker = requireWorker(node)
                val current = cursor ?: worker.stage
                    .queue(this@Connection)
                    .Cursor(port, pausable)
                    .also { cursor = it }
                return current.hasNext(worker)
            }

            override fun next(): T = checkNotNull(cursor) { "Call hasNext() before next() on $path" }.next()
        }
    }
}

internal class Queue<T>(
    private val connection: Connection<T>,
    private val report: ExecutionReport,
) {
    private val path = connection.path
    private val outstanding = AtomicLong()
    private val pendingCleanup = AtomicLong()
    private val discarded = connection.onUndelivered?.let { Channel<T>(Channel.UNLIMITED) }
    internal val channel = CheckpointChannel<T>(connection.capacity, ::discard)

    // hasNext() removes an item from the queue before next() hands it to the stage.
    private val reservations = ConcurrentHashMap.newKeySet<ChannelIterator<T>>()
    val cleanupIdle: Boolean get() = pendingCleanup.get() == 0L

    fun checkReservations() {
        check(reservations.isEmpty()) { "Cannot pause with a reserved item on $path. Call next() before pausing." }
    }

    private val finishedProducers = AtomicInteger()
    private val finishedConsumers = AtomicInteger()
    private val sent = AtomicLong()
    private val received = AtomicLong()
    private val pendingSends = AtomicInteger()
    private val pendingReceives = AtomicInteger()
    private val lastSentAt = AtomicReference<Instant?>()
    private val lastReceivedAt = AtomicReference<Instant?>()

    @Volatile private var status = ChannelStatus.OPEN

    private fun discard(value: T) {
        outstanding.decrementAndGet()
        val queue = discarded ?: return
        // Cancellation handlers cannot suspend.
        pendingCleanup.incrementAndGet()
        val result = queue.trySend(value)
        if (result.isFailure) {
            pendingCleanup.decrementAndGet()
            result.getOrThrow()
        }
    }

    internal fun startCleanup(
        scope: CoroutineScope,
        dag: DagScope,
    ) {
        channel.startTiming()
        val queue = discarded ?: return
        val release = checkNotNull(connection.onUndelivered)
        val cleanup = CleanupContext(path, report, dag, deferFatal = true)
        repeat(connection.cleanupWorkers) {
            // Enter the protected drain before a producer can send, even if cancellation races startup.
            scope.launch(start = CoroutineStart.UNDISPATCHED) {
                withContext(NonCancellable) {
                    for (value in queue) {
                        val start = System.nanoTime()
                        try {
                            cleanup.attempt {
                                coroutineScope { cleanup.release(value) }
                            }
                        } finally {
                            report.cleanupNanos.addAndGet(System.nanoTime() - start)
                            report.undelivered.incrementAndGet()
                            if (pendingCleanup.decrementAndGet() == 0L) report.signalPause()
                        }
                    }
                }
            }
        }
    }

    internal fun finishCleanup() {
        discarded?.close()
    }

    suspend fun send(
        worker: Worker,
        port: Int,
        value: T,
    ) {
        val node = worker.stage
        // Register before checking consumers so a racing last exit cannot miss a blocked send.
        outstanding.incrementAndGet()
        try {
            currentCoroutineContext().ensureActive()
        } catch (cancelled: CancellationException) {
            // The queue hasn't taken ownership yet, so its discard hook won't run.
            discard(value)
            throw cancelled
        }
        if (finishedConsumers.get() == connection.consumers.size) {
            discard(value)
            throw AbandonedChannelException(path, "Send to $path after all consumers returned")
        }
        val pending = worker.begin(Operation.SEND, path)
        pendingSends.incrementAndGet()
        var sentAt: Instant? = null
        try {
            channel.send(value)
            sent.incrementAndGet()
            node.emitted.incrementAndGet(port)
            sentAt = Instant.now()
            lastSentAt.advanceTo(sentAt)
            node.lastProgressAt.advanceTo(sentAt)
        } finally {
            worker.end(pending, sentAt)
            pendingSends.decrementAndGet()
        }
    }

    inner class Cursor(
        private val port: Int,
        pausable: Boolean,
    ) {
        private val iterator = if (pausable) channel.iterator { report.pause.get()?.park() } else channel.iterator(null)
        private var owner: Worker? = null

        suspend fun hasNext(worker: Worker): Boolean {
            check(worker.stage.queue(connection) === this@Queue) { "Iterator for $path belongs to another execution" }
            currentCoroutineContext().ensureActive()
            if (owner != null) return true
            val pending = worker.begin(Operation.RECEIVE, path)
            pendingReceives.incrementAndGet()
            try {
                if (!iterator.hasNext()) return false
                owner = worker
                reservations.add(iterator)
                return true
            } finally {
                worker.end(pending)
                pendingReceives.decrementAndGet()
            }
        }

        fun next(): T {
            val worker = checkNotNull(owner) { "Call hasNext() before next() on $path" }
            val node = worker.stage
            check(worker.canUsePortsOf(node.plan)) { "Cannot receive from $path outside work { ... }" }
            val value = iterator.next()
            reservations.remove(iterator)
            outstanding.decrementAndGet()
            received.incrementAndGet()
            node.received.incrementAndGet(port)
            val now = Instant.now()
            lastReceivedAt.advanceTo(now)
            node.lastProgressAt.advanceTo(now)
            worker.received(now)
            owner = null
            return value
        }
    }

    internal fun consumerFinished() {
        if (finishedConsumers.incrementAndGet() == connection.consumers.size && outstanding.get() != 0L) {
            throw AbandonedChannelException(path, "All consumers of $path returned with unread items")
        }
    }

    internal fun producerFinished() {
        if (finishedProducers.incrementAndGet() == connection.producers.size) {
            channel.close()
            status = ChannelStatus.DRAINING
        }
    }

    internal fun cancel() {
        if (status == ChannelStatus.DRAINING && outstanding.get() == 0L) return
        status = ChannelStatus.CANCELLED
        try {
            channel.cancel()
            reservations.forEach { discard(it.next()) }
            reservations.clear()
        } catch (failure: Exception) {
            report.recordCleanup(path, failure)
        }
    }

    internal fun snapshot(topology: ChannelTopology): ChannelSnapshot {
        val state = status
        val remaining = outstanding.get()
        return ChannelSnapshot(
            path,
            connection.capacity,
            topology.producers,
            topology.consumers,
            sent.get(),
            received.get(),
            pendingSends.get(),
            pendingReceives.get(),
            if (state == ChannelStatus.DRAINING && remaining == 0L) ChannelStatus.CLOSED else state,
            remaining,
            lastSentAt.get(),
            lastReceivedAt.get(),
            pendingCleanup.get(),
            channel.timing(),
        )
    }
}
