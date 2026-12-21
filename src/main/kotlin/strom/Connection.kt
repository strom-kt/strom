package strom

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ChannelIterator
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

fun interface Input<out T> {
    operator fun iterator(): ChannelIterator<T>
}

fun interface Output<in T> {
    suspend fun send(value: T)
}

class AbandonedQueueException(val queuePath: String, message: String) : IllegalStateException(message)

/** A queue owned by one execution. Only the runtime can close or cancel it. */
class Connection<T> internal constructor(
    val path: String,
    val capacity: Int,
    private val onUndelivered: ((T) -> Unit)?,
) {
    internal val producers = mutableSetOf<Node>()
    internal val consumers = mutableSetOf<Node>()
    private val outstanding = AtomicLong()
    private val channel = Channel<T>(capacity, onUndeliveredElement = ::discard)
    // hasNext() removes an item from Kotlin's channel before next() hands it to the stage.
    private val reservations = ConcurrentHashMap.newKeySet<ChannelIterator<T>>()
    private val finishedProducers = AtomicInteger()
    private val finishedConsumers = AtomicInteger()
    private val sent = AtomicLong()
    private val received = AtomicLong()
    private val pendingSends = AtomicInteger()
    private val pendingReceives = AtomicInteger()
    @Volatile private var closed = false

    private fun discard(value: T) {
        outstanding.decrementAndGet()
        onUndelivered?.invoke(value)
    }

    internal fun output(node: Node) = Output<T> { value ->
        // Register before checking consumers so a racing last exit cannot miss a blocked send.
        outstanding.incrementAndGet()
        if (finishedConsumers.get() == consumers.size) {
            discard(value)
            throw AbandonedQueueException(path, "Send to $path after all consumers returned")
        }
        pendingSends.incrementAndGet()
        try {
            channel.send(value)
            sent.incrementAndGet()
            node.emitted.incrementAndGet()
        } finally {
            pendingSends.decrementAndGet()
        }
    }

    internal fun input(node: Node) = Input<T> {
        val iterator = channel.iterator()
        object : ChannelIterator<T> {
            override suspend fun hasNext(): Boolean {
                if (iterator in reservations) return true
                pendingReceives.incrementAndGet()
                try {
                    if (!iterator.hasNext()) return false
                    reservations.add(iterator)
                    return true
                } finally {
                    pendingReceives.decrementAndGet()
                }
            }

            override fun next(): T = iterator.next().also {
                reservations.remove(iterator)
                outstanding.decrementAndGet()
                received.incrementAndGet()
                node.received.incrementAndGet()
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
            closed = true
        }
    }

    internal fun cancel() {
        channel.cancel()
        reservations.forEach { discard(it.next()) }
        reservations.clear()
        closed = true
    }

    internal fun snapshot() = ChannelSnapshot(
        path, capacity, producers.map { it.path }, consumers.map { it.path },
        sent.get(), received.get(), pendingSends.get(), pendingReceives.get(), closed, outstanding.get(),
    )
}
