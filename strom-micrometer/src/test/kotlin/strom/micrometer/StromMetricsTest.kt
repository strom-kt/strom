package strom.micrometer

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.TestCoroutineScheduler
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import strom.ChannelStatus
import strom.DagExecutionException
import strom.ExecutionRegistry
import strom.ExecutionSnapshot
import strom.Status
import strom.SubscriptionOverflowException
import strom.dag
import strom.format
import java.time.Instant
import java.time.temporal.ChronoUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

class StromMetricsTest {
    private val registry = ExecutionRegistry(Duration.ZERO)
    private val meters = SimpleMeterRegistry()

    private fun pipeline(
        gate: CompletableDeferred<Unit>,
        count: Int,
    ) = dag("export") {
        dag("resolve") {
            val queue = channel<Int>("items", 1)
            stage("source") {
                val output = to(queue)
                work { repeat(count) { output.send(it) } }
            }
            stage("sink") {
                val input = from(queue)
                work {
                    gate.await()
                    for (item in input) Unit
                }
            }
        }
    }

    private fun gauge(name: String) =
        meters
            .get("strom.$name")
            .tag("dag", "export")
            .gauge()
            .value()

    private fun counter(name: String) =
        meters
            .get("strom.$name")
            .tag("dag", "export")
            .counter()
            .count()

    private fun outcomes(status: String) =
        meters
            .get("strom.execution.duration")
            .tags("dag", "export", "outcome", status)
            .timer()
            .count()

    @Test
    fun `maximum ages in seconds expose a stalled worker despite recent stage progress`() =
        runTest {
            val drain = CompletableDeferred<Unit>()
            val pipeline = dag("export") {
                val items = channel<Int>("items", 0)
                stage("send", workers = 2) {
                    val output = to(items)
                    work {
                        output.send(1)
                        awaitCancellation()
                    }
                }
                stage("save") {
                    val input = from(items)
                    work {
                        drain.await()
                        for (item in input) awaitCancellation()
                    }
                }
            }
            val older = pipeline.start(this)
            testScheduler.runCurrent()
            // Snapshot timestamps use real time, independent of the test scheduler.
            withContext(Dispatchers.Default) { delay(20) }
            val newer = pipeline.start(this)
            testScheduler.runCurrent()
            drain.complete(Unit)
            testScheduler.runCurrent()
            val recent = newer.snapshot()
            val old = older.snapshot()
            older.cancel()
            newer.cancel()

            fun ExecutionSnapshot.age(since: Instant) = since.until(capturedAt, ChronoUnit.NANOS) / 1_000_000 / 1000.0

            fun ExecutionSnapshot.stalled() = root.child("send").workerSnapshots.single { it.pendingOperations.isNotEmpty() }

            fun ExecutionSnapshot.sendAge() = age(stalled().pendingOperations.single().since)
            assertTrue(old.sendAge() > recent.sendAge())
            val live = LiveGauges(meters)
            val samples = listOf(old, recent)
            live.update(samples)
            val progressAge = samples.maxOf { it.age(it.root.lastProgressAt!!) }
            val workerAge = meters
                .get("strom.stage.worker.progress.age.max")
                .tag("stage", "send")
                .gauge()
                .value()
            assertEquals(progressAge, gauge("execution.progress.age.max"))
            assertEquals(old.age(old.stalled().startedAt!!), workerAge)
            assertEquals(old.sendAge(), gauge("channel.send.age.max"))
            live.update(listOf(recent))
            assertEquals(recent.sendAge(), gauge("channel.send.age.max"))
        }

    @Test
    fun `closed channels expose queued and running cleanup until the last release finishes`() =
        runTest {
            val metrics = StromMetrics(registry, meters, backgroundScope)
            val first = CompletableDeferred<Unit>()
            val second = CompletableDeferred<Unit>()
            val run = dag("export") {
                val items = channel<Int>("items", capacity = 0) { item ->
                    if (item == 1) first.await() else second.await()
                }
                stage("source") {
                    val output = to(items)
                    work { for (item in 1..2) withTimeoutOrNull(10) { output.send(item) } }
                }
                stage("sink") {
                    val input = from(items)
                    work {
                        delay(30)
                        for (item in input) error("unexpected $item")
                    }
                }
            }.start(this, registry)
            testScheduler.advanceUntilIdle()
            val live = run.snapshot()
            assertTrue(live.root.children.all { it.status == Status.COMPLETED })
            assertEquals(ChannelStatus.CLOSED, live.channel("items").status)
            assertEquals(2L, live.channel("items").pendingCleanup)
            assertTrue("pendingCleanup=2" in live.format())
            metrics.collect()
            assertEquals(2.0, gauge("channel.pending.cleanup"))
            first.complete(Unit)
            testScheduler.runCurrent()
            metrics.collect()
            assertEquals(1.0, gauge("channel.pending.cleanup"))
            second.complete(Unit)
            assertEquals(0L, run.await().channel("items").pendingCleanup)
            metrics.collect()
            assertEquals(0.0, gauge("channel.pending.cleanup"))
            metrics.shutdown()
        }

    @Test
    fun `a cancelled receive leaves the queue empty for the replacement reader`() =
        runTest {
            val metrics = StromMetrics(registry, meters, backgroundScope)
            val waiting = CompletableDeferred<Job>()
            val resume = CompletableDeferred<Unit>()
            val discarded = mutableListOf<Int>()
            val taken = mutableListOf<Int>()
            val run = dag("export") {
                val items = channel<Int>("items", capacity = 1) { discarded.add(it) }
                stage("source") {
                    val output = to(items)
                    work {
                        val reader = waiting.await()
                        output.send(1)
                        // Cancel after handoff, before the test dispatcher resumes the reader.
                        reader.cancel()
                        resume.await()
                        output.send(2)
                    }
                }
                stage("sink") {
                    val input = from(items)
                    work {
                        coroutineScope {
                            launch {
                                waiting.complete(coroutineContext.job)
                                for (item in input) taken.add(item)
                            }
                        }
                        for (item in input) taken.add(item)
                    }
                }
            }.start(this, registry)
            testScheduler.runCurrent()
            val live = run.snapshot().channel("items")
            assertEquals(listOf(1), discarded)
            assertEquals(1, live.pendingReceives)
            assertEquals(0L, live.outstanding)
            metrics.collect()
            assertEquals(0.0, gauge("channel.depth"))
            assertEquals(0.0, gauge("channel.full"))
            assertEquals(1.0, gauge("channel.empty"))
            resume.complete(Unit)
            val final = run.await().channel("items")
            assertEquals(listOf(2), taken)
            assertEquals(2L, final.sent)
            assertEquals(1L, final.received)
            assertEquals(0L, final.estimatedDepth)
            metrics.shutdown()
        }

    @Test
    fun `parallel runs share gauges but keep distinct baselines until their final delta`() =
        runTest {
            val metrics = StromMetrics(registry, meters, backgroundScope)
            val first = CompletableDeferred<Unit>()
            val second = CompletableDeferred<Unit>()
            val a = pipeline(first, 3).start(this, registry)
            val b = pipeline(second, 5).start(this, registry)
            testScheduler.runCurrent()
            repeat(2) { metrics.collect() }
            assertEquals(2.0, gauge("execution.running"))
            assertEquals(2.0, gauge("channel.depth"))
            assertEquals(2.0, gauge("channel.full"))
            assertEquals(2.0, gauge("channel.pending.sends"))
            assertEquals(2.0, counter("channel.sent"))
            assertEquals(
                2.0,
                meters
                    .get("strom.stage.workers.active")
                    .tag("stage", "resolve/source")
                    .gauge()
                    .value(),
            )
            assertEquals(
                2.0,
                meters
                    .get("strom.channel.sent")
                    .tag("channel", "resolve/items")
                    .counter()
                    .count(),
            )
            first.complete(Unit)
            a.await()
            testScheduler.runCurrent()
            metrics.collect()
            assertEquals(1.0, gauge("execution.running"))
            assertEquals(4.0, counter("channel.sent"))
            assertEquals(3.0, counter("channel.received"))
            second.complete(Unit)
            b.await()
            testScheduler.runCurrent()
            metrics.collect()
            assertEquals(0.0, gauge("channel.full"))
            assertEquals(0.0, gauge("channel.send.age.max"))
            assertEquals(0.0, gauge("execution.running"))
            assertEquals(8.0, counter("channel.sent"))
            assertEquals(
                8.0,
                meters
                    .get("strom.stage.received")
                    .tag("stage", "resolve/sink")
                    .counter()
                    .count(),
            )
            assertEquals(2L, outcomes("completed"))
            assertTrue(meters.meters.flatMap { it.id.tags }.all { it.key in setOf("dag", "stage", "channel", "outcome") })
            metrics.shutdown()
            assertNull(meters.find("strom.execution.running").gauge())
        }

    @Test
    fun `shutdown flushes short runs without polling or replaying retained history`() =
        runTest {
            val history = ExecutionRegistry()
            val pipeline = pipeline(CompletableDeferred(Unit), 7)
            pipeline.run(history)
            val metrics = StromMetrics(history, meters, this)
            repeat(3) { pipeline.run(history) }
            metrics.shutdown()
            assertEquals(3L, outcomes("completed"))
            assertEquals(21.0, counter("channel.received"))
        }

    @Test
    fun `only stage initialization failures count against a stage`() =
        runTest {
            val history = ExecutionRegistry()
            val metrics = StromMetrics(history, meters, this)
            for (path in listOf("export", "export/nested", "export/export")) {
                val pipeline = dag("export") {
                    resource { check(path != "export") }
                    dag("nested") {
                        resource { check(path != "export/nested") }
                    }
                    stage("export") {
                        resource { check(path != "export/export") }
                        work {}
                    }
                }
                val failure = assertFailsWith<DagExecutionException> { pipeline.run(history) }
                assertEquals(
                    path,
                    history
                        .snapshot(failure.snapshot.id)
                        ?.firstFailure
                        ?.path
                        ?.format(),
                )
            }
            metrics.shutdown()
            assertEquals(3L, outcomes("failed"))
            assertNull(meters.find("strom.stage.failures").tag("stage", "nested").counter())
            assertEquals(
                1.0,
                meters
                    .get("strom.stage.failures")
                    .tag("stage", "export")
                    .counter()
                    .count(),
            )
        }

    @Test
    fun `fatal cleanup and ordinary cleanup are separate from the first stage failure`() =
        runTest {
            val metrics = StromMetrics(registry, meters, this)
            val failing = dag("export") {
                val q = channel<Int>("q") { if (it == 1) throw InternalError("fatal") else error("ordinary") }
                dag("resolve") {
                    stage("fetch") {
                        val output = to(q)
                        work {
                            output.send(1)
                            output.send(2)
                            error("request failed")
                        }
                    }
                }
                stage("sink") {
                    from(q)
                    work { awaitCancellation() }
                }
            }
            val failure = assertFailsWith<DagExecutionException> { failing.run(registry) }
            assertEquals("request failed", failure.cause?.message)
            assertTrue(failure.cause?.suppressed?.single() is InternalError)
            metrics.shutdown()
            assertEquals(1L, outcomes("failed"))
            assertEquals(1.0, counter("execution.cleanup.failures"))
            assertEquals(1.0, counter("execution.cleanup.fatal"))
            assertEquals(
                1.0,
                meters
                    .get("strom.stage.failures")
                    .tag("stage", "resolve/fetch")
                    .counter()
                    .count(),
            )
        }

    @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
    @Test
    fun `periodic sampling observes waiting reads and resets gauges after cancellation`() =
        runTest {
            val metrics = StromMetrics(registry, meters, this)
            val execution = dag("export") {
                val queue = channel<Int>("requests", 0)
                stage("source") {
                    to(queue)
                    work { awaitCancellation() }
                }
                stage("sink", workers = 3) {
                    val input = from(queue)
                    work { for (item in input) Unit }
                }
            }.start(this, registry)
            testScheduler.runCurrent()
            val poll = launch { metrics.collectEvery(5.seconds) }
            testScheduler.runCurrent()
            assertEquals(3.0, gauge("channel.pending.receives"))
            assertTrue(gauge("channel.receive.age.max") >= 0)
            assertNull(meters.find("strom.channel.full").gauge())
            execution.cancel()
            assertFailsWith<CancellationException> { execution.await() }
            testScheduler.advanceTimeBy(4999)
            assertEquals(3.0, gauge("channel.pending.receives"))
            testScheduler.advanceTimeBy(1)
            testScheduler.runCurrent()
            assertEquals(0.0, gauge("channel.pending.receives"))
            assertEquals(1L, outcomes("cancelled"))
            metrics.shutdown()
            poll.join()
        }

    @Test
    fun `manual collection ignores reader scope cancellation without registering new gauges`() =
        runTest {
            val owner = Job()
            val metrics = StromMetrics(registry, meters, CoroutineScope(coroutineContext + owner))
            pipeline(CompletableDeferred(), 2).start(backgroundScope, registry)
            testScheduler.runCurrent()
            metrics.collect()
            assertEquals(1.0, gauge("execution.running"))
            owner.cancelAndJoin()
            repeat(2) { metrics.collect() }
            assertNull(meters.find("strom.execution.running").gauge())
        }

    @Test
    fun `manual collection reports a failed completion reader instead of silently stopping`() =
        runTest {
            supervisorScope {
                meters.counter("strom.execution.duration", "dag", "export", "outcome", "completed")
                val metrics = StromMetrics(registry, meters, this)
                dag("export") {}.run(registry)
                testScheduler.runCurrent()
                val failure = assertFailsWith<IllegalArgumentException> { metrics.collect() }
                assertTrue(failure.message.orEmpty().contains("strom.execution.duration"))
                assertFailsWith<IllegalArgumentException> { metrics.collectEvery(1.seconds) }
                assertFailsWith<IllegalArgumentException> { metrics.shutdown() }
            }
        }

    @Test
    fun `stopping periodic sampling removes gauges but preserves completion tracking and manual sampling`() =
        runTest {
            val metrics = StromMetrics(registry, meters, backgroundScope)
            val gate = CompletableDeferred<Unit>()
            val run = pipeline(gate, 3).start(this, registry)
            testScheduler.runCurrent()
            val poll = launch { metrics.collectEvery(5.seconds) }
            testScheduler.runCurrent()
            assertEquals(1.0, gauge("execution.running"))
            assertEquals(1.0, counter("channel.sent"))
            poll.cancelAndJoin()
            assertNull(meters.find("strom.execution.running").gauge())
            assertNull(meters.find("strom.stage.workers.active").gauge())
            assertNull(meters.find("strom.channel.full").gauge())
            gate.complete(Unit)
            run.await()
            testScheduler.runCurrent()
            assertEquals(1L, outcomes("completed"))
            assertEquals(3.0, counter("channel.sent"))
            val next = pipeline(CompletableDeferred(), 2).start(this, registry)
            testScheduler.runCurrent()
            metrics.collect()
            assertEquals(1.0, gauge("execution.running"))
            assertEquals(1.0, gauge("channel.full"))
            next.cancel()
            assertFailsWith<CancellationException> { next.await() }
            metrics.shutdown()
        }

    @Test
    fun `overflow surfaces after accepted events drain without failing the DAG`() =
        runTest {
            val scheduler = TestCoroutineScheduler()
            val metrics = StromMetrics(registry, meters, CoroutineScope(StandardTestDispatcher(scheduler)), capacity = 1)
            // The reader has a pending receive and room for one buffered completion.
            repeat(4) { dag("export") {}.run(registry) }
            scheduler.runCurrent()
            assertEquals(2L, outcomes("completed"))
            assertFailsWith<SubscriptionOverflowException> { metrics.collect() }
            assertFailsWith<SubscriptionOverflowException> { metrics.shutdown() }
        }

    @Test
    fun `simultaneous polling and completions never double count`() =
        runTest {
            withContext(Dispatchers.Default) {
                val metrics = StromMetrics(registry, meters, this)
                val gate = CompletableDeferred<Unit>()
                val runs = List(60) { pipeline(gate, 11).start(this, registry) }
                metrics.collect()
                gate.complete(Unit)
                val poll = launch {
                    repeat(20) {
                        metrics.collect()
                        yield()
                    }
                }
                runs.forEach { it.await() }
                poll.join()
                metrics.shutdown(10.seconds)
                assertEquals(60L, outcomes("completed"))
                assertEquals(660.0, counter("channel.sent"))
                assertEquals(660.0, counter("channel.received"))
            }
        }
}
