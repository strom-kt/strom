package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class OwnershipTest {
    @Test
    fun `cancellation releases buffered and suspended sends but not received or unsent items`() = runTest {
        val released = mutableListOf<Int>()
        val taken = mutableListOf<Int>()
        val execution = dag("export") {
            val items = channel<Int>("items", capacity = 1, onUndelivered = released::add)
            stage("produce") { Generate(1..4, to(items)) }
            stage("consume") {
                val input = from(items)
                Stage {
                    for (item in input) {
                        taken.add(item)
                        awaitCancellation()
                    }
                }
            }
        }.start(this)

        testScheduler.runCurrent()
        assertEquals(1, execution.snapshot().channel("items").pendingSends)
        execution.cancel()
        assertFailsWith<CancellationException> { execution.await() }
        assertEquals(listOf(1), taken)
        assertEquals(listOf(2, 3), released.sorted())
        assertEquals(0L, execution.snapshot().channel("items").outstanding)
    }

    @Test
    fun `abandoning an iterator releases the reserved item and the remaining buffer`() = runTest {
        val released = mutableListOf<Int>()
        val pipeline = dag("export") {
            val items = channel<Int>("items", onUndelivered = released::add)
            stage("produce") { Generate(1..3, to(items)) }
            stage("peek") {
                val input = from(items)
                Stage {
                    val iterator = input.iterator()
                    assertTrue(iterator.hasNext())
                    assertTrue(iterator.hasNext())
                }
            }
        }
        assertFailsWith<AbandonedQueueException> { pipeline.run() }
        assertEquals(listOf(1, 2, 3), released.sorted())
    }

    @Test
    fun `a send rejected before reaching the native channel releases its item once`() = runTest {
        val released = mutableListOf<Int>()
        val pipeline = dag("export") {
            val items = channel<Int>("items", onUndelivered = released::add)
            stage("produce") {
                val output = to(items)
                Stage {
                    delay(10)
                    output.send(42)
                }
            }
            stage("retire") {
                from(items)
                Stage {}
            }
        }
        assertFailsWith<AbandonedQueueException> { pipeline.run() }
        assertEquals(listOf(42), released)
    }
}
