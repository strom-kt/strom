package strom

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ChannelIterator
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

fun interface Input<out T> {
    operator fun iterator(): ChannelIterator<T>
}

fun interface Output<in T> {
    suspend fun send(value: T)
}

/** A queue owned by one execution. Only the runtime can close or cancel it. */
class Connection<T> internal constructor(val path: String, val capacity: Int) {
    internal val producers = mutableSetOf<Node>()
    internal val consumers = mutableSetOf<Node>()
    private val outstanding = AtomicLong()
    private val channel = Channel<T>(capacity, onUndeliveredElement = { outstanding.decrementAndGet() })
    private val finishedProducers = AtomicInteger()
    private val finishedConsumers = AtomicInteger()
    private val sent = AtomicLong()
    private val received = AtomicLong()
    private val pendingSends = AtomicInteger()
    private val pendingReceives = AtomicInteger()
    @Volatile private var closed = false

    internal fun output(node: Node) = Output<T> { value ->
        // Register before checking consumers so a racing last exit cannot miss a blocked send.
        outstanding.incrementAndGet()
        check(finishedConsumers.get() < consumers.size) { "Send to $path after all consumers returned" }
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
                pendingReceives.incrementAndGet()
                try {
                    return iterator.hasNext()
                } finally {
                    pendingReceives.decrementAndGet()
                }
            }

            override fun next(): T = iterator.next().also {
                outstanding.decrementAndGet()
                received.incrementAndGet()
                node.received.incrementAndGet()
            }
        }
    }

    internal fun consumerFinished() {
        if (finishedConsumers.incrementAndGet() == consumers.size) {
            check(outstanding.get() == 0L) { "All consumers of $path returned with unread items" }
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
        closed = true
    }

    internal fun snapshot() = ChannelSnapshot(
        path, capacity, producers.map { it.path }, consumers.map { it.path },
        sent.get(), received.get(), pendingSends.get(), pendingReceives.get(), closed,
    )
}
