package strom

import kotlinx.coroutines.CancellableContinuation
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.ChannelIterator
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlin.coroutines.resume

// Decide ownership under the lock, but resume outside it:
// an undispatched continuation can run arbitrary stage code immediately.
internal class CheckpointChannel<T>(
    private val capacity: Int,
    private val discard: (T) -> Unit = {},
) {
    private class Pending<T>(
        val value: T,
        val sender: CancellableContinuation<Unit>,
    )

    // Neither null nor an ordinary payload can be used to signal a retry or EOF.
    private object Retry

    private object End

    private val lock = Any()
    private val buffered = ArrayDeque<T>()
    private val senders = ArrayDeque<Pending<T>>()
    private val receivers = ArrayDeque<CancellableContinuation<Any?>>()

    private class Gate {
        val released = CompletableDeferred<Unit>()
    }

    private var gate: Gate? = null
    private var closed = false

    // The transport lock also orders depth changes and timing samples.
    private enum class Fill { EMPTY, PARTIAL, FULL, STOPPED }

    private var fill = Fill.STOPPED
    private var since = 0L
    private var empty = 0L
    private var partial = 0L
    private var full = 0L

    fun startTiming() =
        synchronized(lock) {
            if (capacity > 0) {
                since = System.nanoTime()
                fill = Fill.EMPTY
            }
        }

    private fun account(sample: Boolean = false) {
        if (fill == Fill.STOPPED) return
        val next = when {
            closed && buffered.isEmpty() -> Fill.STOPPED
            buffered.isEmpty() -> Fill.EMPTY
            buffered.size >= capacity -> Fill.FULL
            else -> Fill.PARTIAL
        }
        if (!sample && next == fill) return
        val now = System.nanoTime()
        when (fill) {
            Fill.EMPTY -> empty += now - since
            Fill.PARTIAL -> partial += now - since
            Fill.FULL -> full += now - since
            Fill.STOPPED -> return
        }
        fill = next
        since = now
    }

    fun timing(): BufferTiming? =
        synchronized(lock) {
            if (capacity == 0) return null
            account(sample = true)
            BufferTiming(empty, partial, full)
        }

    suspend fun send(value: T) {
        try {
            currentCoroutineContext().ensureActive()
        } catch (cancelled: CancellationException) {
            discard(value)
            throw cancelled
        }
        if (offer(value, null)) return
        suspendCancellableCoroutine<Unit> { sender ->
            // Capacity or a waiting receiver may have appeared since the fast path.
            val pending = Pending(value, sender)
            if (offer(value, pending)) {
                sender.resume(Unit)
            } else {
                sender.invokeOnCancellation {
                    if (synchronized(lock) { senders.remove(pending) }) discard(value)
                }
            }
        }
    }

    private fun offer(
        value: T,
        pending: Pending<T>?,
    ): Boolean {
        val receiver = synchronized(lock) {
            if (closed) {
                null
            } else if (receivers.isNotEmpty()) {
                receivers.removeFirst()
            } else if (gate != null || buffered.size < capacity) {
                buffered.addLast(value)
                account()
                return true
            } else {
                if (pending != null) senders.addLast(pending)
                return false
            }
        }
        if (receiver == null) {
            discard(value)
            error("Send on closed channel")
        }
        // A matched reader owns the item even if it is cancelled before dispatch.
        receiver.resume(value) { _, _, _ -> discard(value) }
        return true
    }

    fun iterator(onPark: (suspend () -> Unit)? = {}): ChannelIterator<T> =
        object : ChannelIterator<T> {
            private var item: Any? = Retry

            override suspend fun hasNext(): Boolean {
                if (item === Retry) item = take(onPark)
                return item !== End
            }

            @Suppress("UNCHECKED_CAST")
            override fun next(): T {
                check(item !== Retry && item !== End)
                return (item as T).also { item = Retry }
            }
        }

    // Only a receive that frees a waiting sender needs to do work after unlocking.
    private fun poll(pausable: Boolean): Any? {
        val pending: Pending<T>
        val item: T
        synchronized(lock) {
            if (pausable) gate?.let { return it }
            if (buffered.isNotEmpty()) {
                item = buffered.removeFirst()
                if (senders.isEmpty() || buffered.size >= capacity) {
                    account()
                    return item
                }
                pending = senders.removeFirst()
                buffered.addLast(pending.value)
            } else {
                if (senders.isEmpty()) return if (closed) End else Retry
                pending = senders.removeFirst()
                item = pending.value
            }
        }
        pending.sender.resume(Unit)
        return item
    }

    private suspend fun take(onPark: (suspend () -> Unit)?): Any? {
        while (true) {
            currentCoroutineContext().ensureActive()
            val item = poll(onPark != null)
            if (item is Gate) {
                checkNotNull(onPark)()
                item.released.await()
                continue
            }
            if (item !== Retry) return item

            val delivery = suspendCancellableCoroutine<Any?> { reader ->
                synchronized(lock) {
                    // Recheck before parking. This continuation hasn't suspended yet.
                    if ((gate != null && onPark != null) || buffered.isNotEmpty() || senders.isNotEmpty() || closed) {
                        reader.resume(Retry)
                        return@suspendCancellableCoroutine
                    }
                    receivers.addLast(reader)
                }
                reader.invokeOnCancellation { synchronized(lock) { receivers.remove(reader) } }
            }
            if (delivery !== Retry) return delivery
        }
    }

    // Strom only cancels after joining the workers. Queue owns iterator reservations.
    fun cancel() {
        synchronized(lock) {
            check(senders.isEmpty() && receivers.isEmpty())
            closed = true
            account(sample = true)
            fill = Fill.STOPPED
        }
        while (true) {
            val item = synchronized(lock) { if (buffered.isEmpty()) return else buffered.removeFirst() }
            discard(item)
        }
    }

    fun pause() {
        val writers: List<Pending<T>>
        val readers = synchronized(lock) {
            check(gate == null)
            gate = Gate()
            writers = senders.toList()
            senders.clear()
            writers.forEach { buffered.addLast(it.value) }
            account()
            receivers.toList().also { receivers.clear() }
        }
        readers.forEach { it.resume(Retry) }
        writers.forEach { it.sender.resume(Unit) }
    }

    // Only the coordinator can establish that both ends are quiescent and no reservations remain.
    fun capture() =
        synchronized(lock) {
            check(gate != null)
            buffered.toList() to closed
        }

    fun resume() {
        val previous = synchronized(lock) { gate.also { gate = null } }
        previous?.released?.complete(Unit)
    }

    fun close() {
        val readers = synchronized(lock) {
            check(senders.isEmpty())
            closed = true
            account()
            receivers.toList().also { receivers.clear() }
        }
        readers.forEach { it.resume(End) }
    }
}
