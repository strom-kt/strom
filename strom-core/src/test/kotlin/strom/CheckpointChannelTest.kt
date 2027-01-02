package strom

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class CheckpointChannelTest {
    private suspend fun CheckpointChannel<Int>.receive(onPark: suspend () -> Unit = {}): Int? {
        val cursor = iterator(onPark)
        return if (cursor.hasNext()) cursor.next() else null
    }

    @Test
    fun `a single reader sees each producer in order across pauses`() =
        runBlocking {
            withTimeout(30_000) {
                val queue = CheckpointChannel<Int>(2)
                val writers = List(4) { id ->
                    launch(Dispatchers.Default) { repeat(500) { queue.send(it * 4 + id) } }
                }
                val next = IntArray(4)
                repeat(2000) { index ->
                    if (index % 47 == 0) {
                        queue.pause()
                        queue.resume()
                    }
                    val item = checkNotNull(queue.receive())
                    assertEquals(next[item % 4]++, item / 4)
                }
                writers.forEach { it.join() }
                assertEquals(List(4) { 500 }, next.toList())
            }
        }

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
            val second = launch(start = CoroutineStart.UNDISPATCHED) { queue.send(2) }
            queue.pause()
            val receiver = async(start = CoroutineStart.UNDISPATCHED) { queue.receive() }
            receiver.cancelAndJoin()
            second.cancelAndJoin()
            assertEquals(listOf(0, 1), discarded)
            assertEquals(listOf(2), queue.capture().first)
        }

    @Test
    fun `a cancelled handoff is discarded and a nullable reservation survives pause`() =
        runTest {
            val discarded = mutableListOf<Int?>()
            val queue = CheckpointChannel<Int?>(1) { discarded.add(it) }
            val reader = async(start = CoroutineStart.UNDISPATCHED) { queue.iterator().hasNext() }
            queue.send(1)
            reader.cancelAndJoin()
            assertEquals(listOf<Int?>(1), discarded)
            queue.send(null)
            val cursor = queue.iterator()
            assertTrue(cursor.hasNext())
            queue.send(2)
            queue.pause()
            assertEquals(listOf(2), queue.capture().first)
            queue.resume()
            assertTrue(cursor.hasNext())
            assertNull(cursor.next())
            queue.cancel()
            assertEquals(listOf<Int?>(1, 2), discarded)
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
