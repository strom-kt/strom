package strom

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class WorkerSnapshotTest {
    @Test
    fun `stage initialization cannot receive even when a worker starts the execution`() =
        runTest {
            val inner = dag("import") {
                val rows = channel<Int>("rows")
                stage("read") { Generate(1..1, to(rows)) }
                stage("process") {
                    val input = from(rows)
                    Stage {
                        for (row in input) Unit
                        work {}
                    }
                }
            }
            val outer = dag("export") {
                stage("process") {
                    work {
                        val failure = assertFailsWith<DagExecutionException> { inner.run() }
                        assertIs<IllegalStateException>(failure.cause)
                        assertEquals(
                            "import/process",
                            failure.snapshot.firstFailure
                                ?.path
                                ?.format(),
                        )
                        assertEquals(0L, failure.snapshot.channel("rows").received)
                    }
                }
            }.run()
            val worker = outer.root
                .child("process")
                .workerSnapshots
                .single()
            assertEquals(0L, worker.received)
            assertNull(worker.lastProgressAt)
        }

    @Test
    fun `a separate run cannot borrow the calling worker's output even with identical stage paths`() =
        runTest {
            val taken = mutableListOf<Int>()
            dag("export") {
                val items = channel<Int>("items")
                stage("read") {
                    val output = to(items)
                    val inner = strom.dag("export") {
                        stage("read") {
                            Stage {
                                assertFailsWith<IllegalStateException> { output.send(1) }
                                work { assertFailsWith<IllegalStateException> { output.send(2) } }
                            }
                        }
                    }
                    work {
                        inner.run()
                        output.send(3)
                    }
                }
                stage("save") { Collect(from(items), taken) }
            }.run()
            assertEquals(listOf(3), taken)
        }

    @Test
    fun `stage initialization cannot send before workers start`() =
        runTest {
            val failure = assertFailsWith<DagExecutionException> {
                dag("export") {
                    val items = channel<Int>("items")
                    stage("read") {
                        val output = to(items)
                        Stage {
                            output.send(1)
                            work {}
                        }
                    }
                    stage("save") { Collect(from(items), mutableListOf()) }
                }.run()
            }
            assertIs<IllegalStateException>(failure.cause)
            assertEquals(
                "export/read",
                failure.snapshot.firstFailure
                    ?.path
                    ?.format(),
            )
            assertEquals(0L, failure.snapshot.channel("items").outstanding)
        }

    @Test
    fun `worker cleanup cannot send or take a reserved item`() =
        runTest {
            val discarded = mutableListOf<Int>()
            val failure = assertFailsWith<DagExecutionException> {
                dag("export") {
                    val items = channel<Int>("items") { discarded.add(it) }
                    stage("read") {
                        val output = to(items)
                        work {
                            onCleanup { output.send(2) }
                            output.send(1)
                        }
                    }
                    stage("save") {
                        val input = from(items)
                        work {
                            val iterator = input.iterator()
                            check(iterator.hasNext())
                            onCleanup { iterator.next() }
                        }
                    }
                }.run()
            }
            assertIs<AbandonedChannelException>(failure.cause)
            assertEquals(listOf(1), discarded)
            assertEquals(2L, failure.snapshot.cleanupFailures.count)
        }

    @Test
    fun `sequential merge exposes both ends of a deadlock until cancellation`() =
        runTest {
            val execution = dag("cache") {
                val hits = channel<Int>("hits", 1)
                val misses = channel<Int>("misses", 1)
                stage("lookup") {
                    val hit = to(hits)
                    val miss = to(misses)
                    work {
                        miss.send(1)
                        miss.send(2)
                        hit.send(3)
                    }
                }
                stage("merge") {
                    val first = from(hits)
                    val second = from(misses)
                    work {
                        for (item in first) Unit
                        for (item in second) Unit
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            val live = execution.snapshot()
            val producer = live.root
                .child("lookup")
                .workerSnapshots
                .single()
            assertTrue(producer.timing.sendingNanos > 0)
            assertEquals(0L, producer.timing.receivingNanos)
            assertTrue(assertNotNull(live.channel("misses").bufferTiming).fullNanos > 0)
            assertTrue(assertNotNull(live.channel("hits").bufferTiming).emptyNanos > 0)
            assertEquals(0L, live.channel("hits").bufferTiming?.fullNanos)
            assertEquals(1L, producer.emitted)
            assertEquals(1L, live.channel("misses").estimatedDepth)
            val send = producer.pendingOperations.single()
            assertEquals(Operation.SEND, send.operation)
            assertEquals("cache/misses", send.channelPath.format())
            assertEquals(live.channel("misses").path, send.channelPath)
            assertTrue(send.since in assertNotNull(producer.startedAt)..live.capturedAt)
            val read = live.root
                .child("merge")
                .workerSnapshots
                .single()
                .pendingOperations
                .single()
            assertEquals(Operation.RECEIVE, read.operation)
            assertEquals("cache/hits", read.channelPath.format())
            assertEquals(live.channel("hits").path, read.channelPath)
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            for (stage in execution.snapshot().root.children) {
                val worker = stage.workerSnapshots.single()
                assertEquals(Status.CANCELLED, worker.status)
                assertNotNull(worker.finishedAt)
                assertTrue(worker.pendingOperations.isEmpty())
            }
            assertEquals(send, producer.pendingOperations.single())
        }

    @Test
    fun `buffer time follows occupancy and stops when the last item drains`() =
        runTest {
            val sendFirst = CompletableDeferred<Unit>()
            val sendSecond = CompletableDeferred<Unit>()
            val finishProducer = CompletableDeferred<Unit>()
            val takeFirst = CompletableDeferred<Unit>()
            val takeSecond = CompletableDeferred<Unit>()
            val finishConsumer = CompletableDeferred<Unit>()
            val execution = dag("pipeline") {
                val items = channel<Int>("items", 2)
                stage("source") {
                    val output = to(items)
                    work {
                        sendFirst.await()
                        output.send(1)
                        sendSecond.await()
                        output.send(2)
                        finishProducer.await()
                    }
                }
                stage("sink") {
                    val input = from(items)
                    work {
                        takeFirst.await()
                        for (item in input) {
                            if (item == 1) takeSecond.await() else finishConsumer.await()
                        }
                    }
                }
            }.start(this)

            fun checkTiming(
                depth: Long,
                status: ChannelStatus = ChannelStatus.OPEN,
            ) {
                testScheduler.runCurrent()
                val channel = execution.snapshot().channel("items")
                assertEquals(depth, channel.estimatedDepth)
                assertEquals(status, channel.status)
                val before = assertNotNull(channel.bufferTiming)
                val after = assertNotNull(execution.snapshot().channel("items").bufferTiming)

                fun checkCounter(
                    previous: Long,
                    current: Long,
                    ticking: Boolean,
                ) {
                    if (ticking) assertTrue(current > previous) else assertEquals(previous, current)
                }
                checkCounter(before.emptyNanos, after.emptyNanos, depth == 0L && status == ChannelStatus.OPEN)
                checkCounter(before.partialNanos, after.partialNanos, depth == 1L)
                checkCounter(before.fullNanos, after.fullNanos, depth == 2L)
            }

            checkTiming(0)
            sendFirst.complete(Unit)
            checkTiming(1)
            sendSecond.complete(Unit)
            checkTiming(2)
            takeFirst.complete(Unit)
            checkTiming(1)
            finishProducer.complete(Unit)
            checkTiming(1, ChannelStatus.DRAINING)
            takeSecond.complete(Unit)
            // Keep the sink alive so the final snapshot cache cannot hide a ticking clock.
            checkTiming(0, ChannelStatus.CLOSED)
            finishConsumer.complete(Unit)
            execution.await()
        }

    @Test
    fun `overlapping send and receive count once and stop at cancellation`() =
        runTest {
            val execution = dag("pipeline") {
                val a = channel<Int>("a", 0)
                val b = channel<Int>("b", 0)
                stage("source") {
                    to(a)
                    work { awaitCancellation() }
                }
                stage("middle") {
                    val input = from(a)
                    val output = to(b)
                    work {
                        coroutineScope {
                            async { output.send(1) }
                            for (item in input) Unit
                        }
                    }
                }
                stage("sink") {
                    from(b)
                    work { awaitCancellation() }
                }
            }.start(this)
            testScheduler.runCurrent()

            fun timing() =
                execution
                    .snapshot()
                    .root
                    .child("middle")
                    .workerSnapshots
                    .single()
                    .timing
            val before = timing()
            val after = timing()
            assertTrue(after.bothNanos > before.bothNanos)
            assertEquals(before.receivingNanos, after.receivingNanos)
            assertEquals(before.sendingNanos, after.sendingNanos)
            assertEquals(before.processingNanos, after.processingNanos)
            assertNull(execution.snapshot().channel("a").bufferTiming)
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            assertEquals(timing(), timing())
        }

    @Test
    fun `child coroutines report simultaneous reads under their shared worker`() =
        runTest {
            val ready = CompletableDeferred<Unit>()
            val execution = dag("cache") {
                val channels = listOf(channel<Int>("hits"), channel<Int>("misses"))
                stage("lookup") {
                    val outputs = channels.map { to(it) }
                    work {
                        ready.await()
                        outputs.forEach { it.send(1) }
                    }
                }
                stage("merge") {
                    val inputs = channels.map { from(it) }
                    work {
                        coroutineScope { inputs.map { async { for (item in it) Unit } }.awaitAll() }
                    }
                }
            }.start(this)
            testScheduler.runCurrent()
            val reads = execution
                .snapshot()
                .root
                .child("merge")
                .workerSnapshots
                .single()
                .pendingOperations
            assertEquals(setOf("cache/hits", "cache/misses"), reads.map { it.channelPath.format() }.toSet())
            ready.complete(Unit)
            execution.await()
            val worker = execution
                .snapshot()
                .root
                .child("merge")
                .workerSnapshots
                .single()
            assertEquals(Status.COMPLETED, worker.status)
            assertEquals(2L, worker.received)
            assertNotNull(worker.lastProgressAt)
            assertTrue(worker.pendingOperations.isEmpty())
        }

    @Test
    fun `a busy peer cannot hide a worker stalled outside Strom`() =
        runTest {
            val execution = dag("export") {
                val items = channel<Int>("items")
                stage("produce") { Generate(1..5, to(items)) }
                stage("fetch", workers = 2) {
                    val input = from(items)
                    work { for (item in input) if (item == 1) awaitCancellation() }
                }
            }.start(this)
            testScheduler.runCurrent()
            val stage = execution.snapshot().root.child("fetch")
            val stalled = stage.workerSnapshots.single { it.status == Status.RUNNING }
            assertEquals(1L, stalled.received)
            assertTrue(stalled.pendingOperations.isEmpty())
            val peer = stage.workerSnapshots.single { it.status == Status.COMPLETED }
            assertEquals(4L, peer.received)
            assertEquals(5L, stage.received)
            assertEquals(1, stage.activeWorkers)
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
        }
}
