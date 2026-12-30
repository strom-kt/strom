package strom

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

class PipelineTest {
    @OptIn(ExperimentalCoroutinesApi::class)
    @Test
    fun `batch flushes on first item deadline, size or input closure`() =
        runTest {
            val received = mutableListOf<Pair<Long, List<Int>>>()
            dag("export") {
                val ids = channel<Int>("ids")
                val requests = channel<List<Int>>("requests")
                stage("read") {
                    val output = to(ids)
                    work {
                        delay(7.seconds)
                        output.send(1)
                        delay(3.seconds)
                        output.send(2)
                        delay(4.seconds)
                        for (id in 3..6) output.send(id)
                        delay(6.seconds)
                        output.send(7)
                    }
                }
                stage("batch") { Batch(from(ids), to(requests), size = 3, maxWait = 5.seconds) }
                stage("fetch") {
                    val input = from(requests)
                    work {
                        for (batch in input) received.add(testScheduler.currentTime to batch)
                    }
                }
            }.run()
            assertEquals(
                listOf(
                    12_000L to listOf(1, 2),
                    14_000L to listOf(3, 4, 5),
                    19_000L to listOf(6),
                    20_000L to listOf(7),
                ),
                received,
            )
        }

    @Test
    fun `workers compete for items and the sink drains after the last worker`() =
        runTest {
            val squares = mutableListOf<Int>()
            val allBusy = CompletableDeferred<Unit>()
            var started = 0
            val pipeline = dag("squares") {
                val numbers = channel<Int>("numbers", 1)
                val results = channel<Int>("results", 1)
                stage("generate") { Generate(1..100, to(numbers)) }
                stage("square", workers = 4) {
                    val input = from(numbers)
                    val output = to(results)
                    work {
                        for (n in input) {
                            if (++started == 4) allBusy.complete(Unit)
                            allBusy.await()
                            output.send(n * n)
                        }
                    }
                }
                stage("collect") { Collect(from(results), squares) }
            }

            pipeline.run()
            assertEquals((1..100).map { it * it }, squares.sorted())
        }

    @Test
    fun `CPU and GPU stages share requests without duplicating work`() =
        runTest {
            val cpu = mutableListOf<Int>()
            val gpu = mutableListOf<Int>()
            val gpuBusy = CompletableDeferred<Unit>()
            dag("inference") {
                val requests = channel<Int>("requests", 1)
                stage("generate") { Generate(1..100, to(requests)) }
                stage("gpu") {
                    val input = from(requests)
                    work {
                        for (id in input) {
                            gpu.add(id)
                            gpuBusy.complete(Unit)
                            break // The GPU is available for only one request.
                        }
                    }
                }
                stage("cpu") {
                    val input = from(requests)
                    work {
                        gpuBusy.await()
                        for (id in input) cpu.add(id)
                    }
                }
            }.run()

            assertEquals(1, gpu.size)
            assertEquals((1..100).toList(), (cpu + gpu).sorted())
        }

    @Test
    fun `cache hits bypass batching and the last partial batch keeps the shared output open`() =
        runTest {
            val jobs = mutableListOf<String>()
            val batches = mutableListOf<List<Int>>()
            val release = CompletableDeferred<Unit>()
            val partialBatch = CompletableDeferred<Unit>()
            val pipeline = dag("export") {
                val ids = channel<Int>("ids")
                val resolved = channel<String>("resolved", 1)
                stage("extract") { Generate(1..7, to(ids)) }
                dag("resolve") {
                    val misses = channel<Int>("misses", 1)
                    val requests = channel<List<Int>>("requests", 1)
                    stage("lookup") { Lookup(from(ids), to(resolved), to(misses)) }
                    stage("batch") { Batch(from(misses), to(requests), size = 3) }
                    stage("fetch") {
                        val input = from(requests)
                        val output = to(resolved)
                        work {
                            for (batch in input) {
                                batches.add(batch)
                                if (batch.size < 3) {
                                    partialBatch.complete(Unit)
                                    release.await()
                                }
                                for (id in batch) output.send("fetched:$id")
                            }
                        }
                    }
                }
                stage("write") { Collect(from(resolved), jobs) }
            }

            val execution = pipeline.start(this)
            partialBatch.await()
            testScheduler.runCurrent()
            val snapshot = execution.snapshot()
            assertEquals(
                Status.COMPLETED,
                snapshot.root
                    .child("resolve")
                    .child("lookup")
                    .status,
            )
            assertEquals(Status.RUNNING, snapshot.root.child("resolve").status)
            assertEquals(ChannelStatus.OPEN, snapshot.channel("resolved").status)
            assertTrue("cached:6" in jobs)
            release.complete(Unit)
            execution.await()

            assertEquals(listOf(listOf(1, 3, 5), listOf(7)), batches)
            assertEquals(listOf("cached:2", "cached:4", "cached:6", "fetched:1", "fetched:3", "fetched:5", "fetched:7"), jobs.sorted())
            assertEquals(7L, execution.snapshot().channel("resolved").received)
            assertTrue(execution.snapshot().channels.all { it.status == ChannelStatus.CLOSED })
        }

    @Test
    fun `one writer drains attributable errors from several stages while good items continue`() =
        runTest {
            data class Failure(
                val stage: String,
                val id: Int,
            )
            val failures = mutableListOf<Failure>()
            val accepted = mutableListOf<Int>()
            val pipeline = dag("validation") {
                val ids = channel<Int>("ids", 1)
                val errors = channel<Failure>("errors", 1)
                stage("read") {
                    val output = to(ids)
                    val error = to(errors)
                    work {
                        for (id in 1..6) {
                            if (id == 2) error.send(Failure("read", id)) else output.send(id)
                        }
                    }
                }
                stage("check", workers = 2) {
                    val input = from(ids)
                    val error = to(errors)
                    work {
                        for (id in input) {
                            if (id % 3 == 0) error.send(Failure("check", id)) else accepted.add(id)
                        }
                    }
                }
                stage("report") { Collect(from(errors), failures) }
            }

            pipeline.run()
            assertEquals(listOf(1, 4, 5), accepted.sorted())
            assertEquals(listOf(Failure("read", 2), Failure("check", 3), Failure("check", 6)), failures.sortedBy { it.id })
        }

    private class Lookup(
        val ids: Input<Int>,
        val hits: Output<String>,
        val misses: Output<Int>,
    ) : Stage {
        override suspend fun StageScope.initialize(): Work =
            work {
                for (id in ids) {
                    if (id % 2 == 0) hits.send("cached:$id") else misses.send(id)
                }
            }
    }
}

internal class Generate<T>(
    val values: Iterable<T>,
    val output: Output<T>,
) : Stage {
    override suspend fun StageScope.initialize(): Work =
        work {
            for (value in values) output.send(value)
        }
}

internal class Collect<T>(
    val input: Input<T>,
    val values: MutableList<T>,
) : Stage {
    override suspend fun StageScope.initialize(): Work =
        work {
            for (value in input) values.add(value)
        }
}
