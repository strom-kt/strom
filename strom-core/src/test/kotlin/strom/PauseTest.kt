package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

class PauseTest {
    @Test
    fun `a matched reader finishes processing before the pause even when dispatch is pending`() =
        runTest {
            val send = CompletableDeferred<Unit>()
            val matched = CompletableDeferred<Unit>()
            val seen = mutableListOf<Int>()
            val run = dag("pipeline") {
                val items = channel<Int>("items", 0)
                stage("source") {
                    val output = to(items)
                    work {
                        send.await()
                        // Schedule the coordinator just ahead of the reader on this dispatcher.
                        matched.complete(Unit)
                        output.send(1)
                        delay(10)
                        pauseIfRequested()
                        output.send(2)
                    }
                }
                dag("nested") {
                    stage("sink", workers = 2) {
                        val input = from(items)
                        work {
                            for (id in input) {
                                delay(50)
                                seen.add(id)
                            }
                        }
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            send.complete(Unit)
            matched.await()
            assertTrue(seen.isEmpty())
            assertTrue(
                run.withPaused {
                    assertEquals(listOf(1), seen)
                    delay(100)
                    assertEquals(1, run.snapshot().channel("items").sent)
                    assertFailsWith<IllegalStateException> { run.withPaused {} }
                },
            )
            run.await()
            assertEquals(listOf(1, 2), seen)
            assertFalse(run.withPaused { error("already finished") })
        }

    @Test
    fun `full channels overflow until the explicit boundary and drain after a failed pause block`() =
        runTest {
            val seen = mutableListOf<Int>()
            val run = dag("pipeline") {
                val items = channel<Int>("items", 2)
                stage("source") {
                    val output = to(items)
                    work {
                        repeat(1000) { output.send(it) }
                        pauseIfRequested()
                        output.send(1000)
                    }
                }
                stage("sink") {
                    val input = from(items)
                    work {
                        delay(10)
                        for (id in input) seen.add(id)
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            assertEquals(1, run.snapshot().channel("items").pendingSends)
            assertFailsWith<IllegalArgumentException> {
                run.withPaused {
                    assertTrue(seen.isEmpty())
                    assertEquals(1000L, run.snapshot().channel("items").outstanding)
                    throw IllegalArgumentException("save failed")
                }
            }
            run.await()
            assertEquals((0..1000).toList(), seen)
        }

    @Test
    fun `timeouts release empty readers and subsequent pauses have their own acknowledgements`() =
        runTest {
            val seen = mutableListOf<Int>()
            val run = dag("pipeline") {
                val items = channel<Int>("items", 0)
                stage("source") {
                    val output = to(items)
                    work {
                        repeat(3) {
                            delay(100)
                            pauseIfRequested()
                            output.send(it)
                        }
                    }
                }
                stage("sink") {
                    val input = from(items)
                    work { for (id in input) seen.add(id) }
                }
            }.start(this)
            assertNull(withTimeoutOrNull(10) { run.withPaused { error("not ready") } })
            repeat(3) { index ->
                if (index > 0) testScheduler.runCurrent()
                assertTrue(
                    run.withPaused {
                        delay(200)
                        assertEquals((0 until index).toList(), seen)
                    },
                )
            }
            run.await()
            assertEquals(listOf(0, 1, 2), seen)
        }

    @Test
    fun `pausing with a reservation fails without losing the reserved value`() =
        runTest {
            var seen = 0
            val run = dag("pipeline") {
                val items = channel<Int>("items")
                stage("source") { Generate(42..42, to(items)) }
                stage("sink") {
                    val input = from(items, pausable = false)
                    work {
                        val cursor = input.iterator()
                        assertTrue(cursor.hasNext())
                        pauseIfRequested()
                        seen = cursor.next()
                    }
                }
            }.start(this)
            val error = assertFailsWith<IllegalStateException> { run.withPaused { error("unsafe") } }
            assertTrue("reserved item" in error.message.orEmpty())
            run.await()
            assertEquals(42, seen)
        }

    @Test
    fun `a child read cannot acknowledge a pause for the whole worker`() =
        runTest {
            val run = dag("pipeline") {
                val items = channel<Int>("items")
                stage("source") {
                    val output = to(items)
                    work {
                        delay(100)
                        output.send(1)
                    }
                }
                stage("sink") {
                    val input = from(items)
                    work { coroutineScope { async { for (id in input) assertEquals(1, id) }.await() } }
                }
            }.start(this)
            testScheduler.runCurrent()
            val error = assertFailsWith<IllegalStateException> { run.withPaused { error("unsafe") } }
            assertTrue("child coroutines" in error.message.orEmpty())
            run.await()
            Unit
        }

    @Test
    fun `a timed batch holds its partial batch until the pause ends`() =
        runTest {
            val seen = mutableListOf<List<Int>>()
            val run = dag("pipeline") {
                val items = channel<Int>("items")
                val groups = channel<List<Int>>("groups")
                stage("source") {
                    val output = to(items)
                    work {
                        output.send(1)
                        delay(10)
                        pauseIfRequested()
                        output.send(2)
                    }
                }
                stage("group") { Batch(from(items), to(groups), 3, 50.milliseconds) }
                stage("sink") { Collect(from(groups), seen) }
            }.start(this)
            testScheduler.runCurrent()
            assertTrue(
                run.withPaused {
                    delay(100)
                    assertEquals(0L, run.snapshot().channel("groups").sent)
                },
            )
            run.await()
            assertEquals(listOf(listOf(1), listOf(2)), seen)
        }

    @Test
    fun `children of the pause block finish before workers resume`() =
        runTest {
            val events = mutableListOf<String>()
            val run = dag("pipeline") {
                stage("source") {
                    work {
                        pauseIfRequested()
                        events.add("worker")
                    }
                }
            }.start(this)
            assertTrue(
                run.withPaused {
                    launch {
                        delay(10)
                        events.add("child")
                    }
                },
            )
            run.await()
            assertEquals(listOf("child", "worker"), events)
        }

    @Test
    fun `a pause requested during sibling failure cannot delay cleanup`() =
        runTest {
            supervisorScope {
                val cleanup = CompletableDeferred<Unit>()
                val run = dag("pipeline") {
                    stage("source") {
                        work {
                            onCleanup { cleanup.await() }
                            awaitCancellation()
                        }
                    }
                    stage("failure") { work { error("stop") } }
                }.start(this)
                testScheduler.runCurrent()
                try {
                    assertEquals(false, withTimeoutOrNull(100) { run.withPaused { error("unsafe") } })
                } finally {
                    cleanup.complete(Unit)
                }
                assertFailsWith<DagExecutionException> { run.await() }
            }
            Unit
        }

    @Test
    fun `execution cancellation unwinds the pause block before worker cleanup`() =
        runTest {
            val events = mutableListOf<String>()
            val run = dag("pipeline") {
                stage("source") {
                    work {
                        onCleanup { events.add("cleanup") }
                        pauseIfRequested()
                    }
                }
            }.start(this)
            val pause = async(start = CoroutineStart.UNDISPATCHED) {
                run.withPaused {
                    try {
                        events.add("paused")
                        awaitCancellation()
                    } finally {
                        events.add("released")
                    }
                }
            }
            testScheduler.runCurrent()
            run.cancel()
            assertFailsWith<CancellationException> { pause.await() }
            assertFailsWith<CancellationException> { run.await() }
            assertEquals(listOf("paused", "released", "cleanup"), events)
        }
}
