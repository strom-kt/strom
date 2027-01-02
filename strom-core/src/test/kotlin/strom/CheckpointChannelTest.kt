package strom

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull

// Test-only reference model. A receiver either takes ownership under the lock or waits
// for a state change. Wakeups never carry values, so cancellation cannot lose a handoff.
private class CheckpointChannel<T : Any>(
    private val capacity: Int,
    private val discard: (T) -> Unit = {},
) {
    private class Pending<T>(
        val value: T,
    ) {
        val accepted = CompletableDeferred<Unit>()
    }

    private val lock = Mutex()
    private val buffered = ArrayDeque<T>()
    private val senders = ArrayDeque<Pending<T>>()
    private var changed = CompletableDeferred<Unit>()
    private var paused = false
    private var closed = false

    private fun signal() {
        val previous = changed
        changed = CompletableDeferred()
        previous.complete(Unit)
    }

    private fun acceptFirst(): T {
        val sender = senders.removeFirst()
        sender.accepted.complete(Unit)
        return sender.value
    }

    suspend fun send(value: T) {
        var waiting: Pending<T>? = null
        try {
            val pending = lock.withLock {
                currentCoroutineContext().ensureActive()
                check(!closed)
                if (paused || buffered.size < capacity) {
                    buffered.addLast(value)
                    if (!paused) signal()
                    return
                }
                val sender = Pending(value)
                waiting = sender
                senders.addLast(sender)
                signal()
                sender
            }
            pending.accepted.await()
        } catch (failure: Throwable) {
            val sender = waiting
            if (sender == null || withContext(NonCancellable) { lock.withLock { senders.remove(sender) } }) {
                discard(value)
            }
            throw failure
        }
    }

    suspend fun receive(onPark: () -> Unit = {}): T? {
        while (true) {
            val wake = lock.withLock {
                currentCoroutineContext().ensureActive()
                when {
                    paused -> {
                        onPark()
                    }

                    buffered.isNotEmpty() -> {
                        val item = buffered.removeFirst()
                        if (buffered.size < capacity && senders.isNotEmpty()) {
                            buffered.addLast(acceptFirst())
                        }
                        return item
                    }

                    senders.isNotEmpty() -> {
                        return acceptFirst()
                    }

                    closed -> {
                        return null
                    }
                }
                changed
            }
            wake.await()
        }
    }

    suspend fun pause() =
        lock.withLock {
            paused = true
            while (senders.isNotEmpty()) buffered.addLast(acceptFirst())
            signal()
        }

    // The coordinator must wait for producers to park or finish before capturing.
    suspend fun capture() =
        lock.withLock {
            check(paused)
            buffered.toList() to closed
        }

    suspend fun resume() =
        lock.withLock {
            paused = false
            signal()
        }

    suspend fun close() =
        lock.withLock {
            check(senders.isEmpty())
            closed = true
            if (!paused) signal()
        }
}

class CheckpointChannelTest {
    @Test
    fun `a stalled sink does not delay fan-out and capacity is enforced again after resume`() =
        runTest {
            for (capacity in listOf(0, 1, 2, 64)) {
                val queue = CheckpointChannel<Int>(capacity)
                val producer = launch(start = CoroutineStart.UNDISPATCHED) {
                    repeat(10_000) { queue.send(it) }
                }
                assertFalse(producer.isCompleted)
                queue.pause()
                producer.join()
                val (items, closed) = queue.capture()
                assertEquals((0 until 10_000).toList(), items)
                assertFalse(closed)
                queue.resume()
                val next = launch(start = CoroutineStart.UNDISPATCHED) { queue.send(10_000) }
                repeat(10_000 - capacity) { assertEquals(it, queue.receive()) }
                testScheduler.runCurrent()
                assertFalse(next.isCompleted)
                assertEquals(10_000 - capacity, queue.receive())
                next.join()
                queue.close()
                for (i in (10_001 - capacity)..10_000) assertEquals(i, queue.receive())
                assertNull(queue.receive())
            }
        }

    @Test
    fun `empty receive parks without false EOF and a closed backlog can be restored`() =
        runTest {
            val queue = CheckpointChannel<Int>(0)
            val parked = CompletableDeferred<Unit>()
            var parks = 0
            val receiver = async(start = CoroutineStart.UNDISPATCHED) {
                queue.receive {
                    parks++
                    parked.complete(Unit)
                }
            }
            queue.pause()
            parked.await()
            queue.send(7)
            queue.send(3)
            queue.close()
            testScheduler.runCurrent()
            assertEquals(1, parks)
            assertFalse(receiver.isCompleted)
            val (items, closed) = queue.capture()
            val restored = CheckpointChannel<Int>(0)
            restored.pause()
            items.forEach { restored.send(it) }
            if (closed) restored.close()
            restored.resume()
            queue.resume()
            assertEquals(7, receiver.await())
            assertEquals(7, restored.receive())
            for (q in listOf(queue, restored)) {
                assertEquals(3, q.receive())
                assertNull(q.receive())
            }
        }

    @Test
    fun `repeated pauses admit another burst even before the previous backlog drains`() =
        runTest {
            val queue = CheckpointChannel<Int>(1)
            queue.send(0)
            repeat(10) { i ->
                val sender = launch(start = CoroutineStart.UNDISPATCHED) { queue.send(i + 1) }
                assertFalse(sender.isCompleted)
                queue.pause()
                sender.join()
                assertEquals((0..i + 1).toList(), queue.capture().first)
                queue.resume()
            }
        }

    @Test
    fun `cancellation on either side of pause leaves exactly one owner`() =
        runTest {
            val discarded = mutableListOf<Int>()
            val queue = CheckpointChannel<Int>(0) { discarded.add(it) }
            launch {
                cancel()
                queue.send(0)
            }.join()
            val first = launch(start = CoroutineStart.UNDISPATCHED) { queue.send(1) }
            first.cancelAndJoin()
            val receiver = async(start = CoroutineStart.UNDISPATCHED) { queue.receive() }
            val second = launch(start = CoroutineStart.UNDISPATCHED) { queue.send(2) }
            queue.pause()
            receiver.cancelAndJoin()
            second.cancelAndJoin()
            assertEquals(listOf(0, 1), discarded)
            assertEquals(listOf(2), queue.capture().first)
        }

    @Test
    fun `concurrent sends and receives survive racing pauses`() =
        runBlocking {
            withTimeout(30_000) {
                for (capacity in listOf(0, 1, 8)) {
                    val queue = CheckpointChannel<Int>(capacity)
                    val readers = List(4) {
                        async(Dispatchers.Default) {
                            buildList { while (true) add(queue.receive() ?: break) }
                        }
                    }
                    val writers = List(4) { producer ->
                        async(Dispatchers.Default) {
                            repeat(1000) { queue.send(producer * 1000 + it) }
                        }
                    }
                    repeat(100) {
                        queue.pause()
                        yield()
                        queue.resume()
                        yield()
                    }
                    writers.awaitAll()
                    queue.close()
                    assertEquals((0 until 4000).toList(), readers.awaitAll().flatten().sorted())
                }
            }
        }
}
