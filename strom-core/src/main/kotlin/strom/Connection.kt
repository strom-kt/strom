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
    public operator fun iterator(): ChannelIterator<T>
}

public fun interface Output<in T> {
    public suspend fun send(value: T)
}

public class AbandonedQueueException(public val queuePath: String, message: String) : IllegalStateException(message)

/** A queue owned by one execution. Only the runtime can close or cancel it. */
public class Connection<T> internal constructor(
    public val path: String,
    private val cleanupPath: String,
    public val capacity: Int,
    private val cleanupWorkers: Int,
    private val onUndelivered: (suspend CleanupContext.(T) -> Unit)?,
    private val report: ExecutionReport,
) {
    internal val producers = mutableSetOf<Node>()
    internal val consumers = mutableSetOf<Node>()
    private val outstanding = AtomicLong()
    private val pendingCleanup = AtomicLong()
    private val discarded = onUndelivered?.let { Channel<T>(Channel.UNLIMITED) }
    private val channel = Channel<T>(capacity, onUndeliveredElement = ::discard)
    // hasNext() removes an item from Kotlin's channel before next() hands it to the stage.
    private val reservations = ConcurrentHashMap.newKeySet<ChannelIterator<T>>()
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
        // Kotlin's undelivered-element hook cannot suspend, even during channel cancellation.
        pendingCleanup.incrementAndGet()
        val result = queue.trySend(value)
        if (result.isFailure) {
            pendingCleanup.decrementAndGet()
            result.getOrThrow()
        }
    }

    internal fun startCleanup(scope: CoroutineScope) {
        val queue = discarded ?: return
        val release = checkNotNull(onUndelivered)
        val cleanup = CleanupContext(cleanupPath, report, deferFatal = true)
        repeat(cleanupWorkers) {
            // Enter the protected drain before a producer can send, even if cancellation races startup.
            scope.launch(start = CoroutineStart.UNDISPATCHED) {
                withContext(NonCancellable) {
                    for (value in queue) {
                        try {
                            cleanup.attempt {
                                coroutineScope { cleanup.release(value) }
                            }
                        } finally {
                            pendingCleanup.decrementAndGet()
                        }
                    }
                }
            }
        }
    }

    internal fun finishCleanup() {
        discarded?.close()
    }

    private fun requireWorker(worker: Worker?, node: Node): Worker {
        check(worker != null && worker.canUsePortsOf(node)) {
            "Channel $path can only be used inside work { ... } of stage ${node.path}"
        }
        return worker
    }

    internal fun output(node: Node) = Output<T> { value ->
        val context = currentCoroutineContext()
        val worker = requireWorker(context[Worker], node)
        // Register before checking consumers so a racing last exit cannot miss a blocked send.
        outstanding.incrementAndGet()
        try {
            context.ensureActive()
        } catch (cancelled: CancellationException) {
            // The native channel hasn't taken ownership yet, so its discard hook won't run.
            discard(value)
            throw cancelled
        }
        if (finishedConsumers.get() == consumers.size) {
            discard(value)
            throw AbandonedQueueException(path, "Send to $path after all consumers returned")
        }
        val pending = worker.begin(Operation.SEND, path)
        pendingSends.incrementAndGet()
        var sentAt: Instant? = null
        try {
            channel.send(value)
            sent.incrementAndGet()
            node.emitted.incrementAndGet()
            sentAt = Instant.now()
            lastSentAt.advanceTo(sentAt)
            node.lastProgressAt.advanceTo(sentAt)
        } finally {
            worker.end(pending, sentAt)
            pendingSends.decrementAndGet()
        }
    }

    internal fun input(node: Node) = Input<T> {
        val iterator = channel.iterator()
        object : ChannelIterator<T> {
            // next() is not suspending, so remember who reserved the item in hasNext().
            private var owner: Worker? = null

            override suspend fun hasNext(): Boolean {
                val context = currentCoroutineContext()
                val worker = requireWorker(context[Worker], node)
                context.ensureActive()
                if (iterator in reservations) return true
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

            override fun next(): T {
                val worker = checkNotNull(owner) { "Call hasNext() before next() on $path" }
                requireWorker(worker, node)
                val value = iterator.next()
                reservations.remove(iterator)
                outstanding.decrementAndGet()
                received.incrementAndGet()
                node.received.incrementAndGet()
                val now = Instant.now()
                lastReceivedAt.advanceTo(now)
                node.lastProgressAt.advanceTo(now)
                worker.received(now)
                owner = null
                return value
            }
        }
    }

    internal fun consumerFinished() {
        if (finishedConsumers.incrementAndGet() == consumers.size && outstanding.get() != 0L) {
            throw AbandonedQueueException(path, "All consumers of $path returned with unread items")
        }
    }

    internal fun producerFinished() {
        if (finishedProducers.incrementAndGet() == producers.size) {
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
            report.recordCleanup(cleanupPath, failure)
        }
    }

    internal fun snapshot(): ChannelSnapshot {
        val state = status
        val remaining = outstanding.get()
        return ChannelSnapshot(
            path, capacity, producers.map { it.path }, consumers.map { it.path },
            sent.get(), received.get(), pendingSends.get(), pendingReceives.get(),
            if (state == ChannelStatus.DRAINING && remaining == 0L) ChannelStatus.CLOSED else state,
            remaining, lastSentAt.get(), lastReceivedAt.get(), pendingCleanup.get(),
        )
    }
}
