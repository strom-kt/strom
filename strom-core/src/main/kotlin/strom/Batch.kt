package strom

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.selects.select
import kotlin.time.Duration

/**
 * Each worker sends up to `size` items at a time and flushes its partial batch on normal input exhaustion.
 * The first item starts that batch's timer. Later items do not reset it. When `maxWait` expires,
 * the worker attempts to send the batch, which can still suspend under backpressure.
 * Both `size` and `maxWait` must be positive. Omit `maxWait` or use [Duration.INFINITE] for no deadline.
 *
 * `onDiscard` releases items still in the worker's buffer on failure or cancellation.
 * It follows the [CleanupScope.onCleanup] contract. Each failed discard is recorded separately.
 * Once a send starts, the output channel owns the batch, even if the send is cancelled.
 */
public class Batch<T>(
    private val input: Input<T>,
    private val output: Output<List<T>>,
    private val size: Int,
    private val maxWait: Duration,
    private val onDiscard: (suspend (T) -> Unit)? = null,
) : Stage {
    public constructor(
        input: Input<T>,
        output: Output<List<T>>,
        size: Int,
        onDiscard: (suspend (T) -> Unit)? = null,
    ) : this(input, output, size, Duration.INFINITE, onDiscard)

    init {
        require(size > 0) { "size must be positive" }
        require(maxWait.isPositive()) { "maxWait must be positive" }
    }

    override suspend fun StageScope.initialize(): Work =
        work {
            var buffer = mutableListOf<T>()
            if (onDiscard != null) {
                onCleanup {
                    for (item in buffer) {
                        attempt { onDiscard(item) }
                    }
                }
            }

            suspend fun flush() {
                val batch = buffer
                buffer = mutableListOf()
                output.send(batch)
            }

            if (maxWait.isInfinite() || size == 1) {
                for (element in input) {
                    buffer.add(element)
                    if (buffer.size == size) flush()
                }
            } else {
                coroutineScope {
                    val iterator = input.iterator()
                    var deadline: Deferred<Unit>? = null
                    while (true) {
                        val timer = deadline
                        val available = if (timer == null) {
                            iterator.hasNext()
                        } else {
                            // Keep the receive alive across a flush. Cancelling it could discard a racing item.
                            val pending = async(start = CoroutineStart.UNDISPATCHED) { iterator.hasNext() }
                            select {
                                timer.onAwait {
                                    flush()
                                    pending.await()
                                }
                                pending.onAwait { it }
                            }
                        }
                        if (!available) break
                        buffer.add(iterator.next())
                        if (buffer.size == size) {
                            deadline?.cancel()
                            deadline = null
                            flush()
                        } else if (buffer.size == 1) {
                            deadline = async(start = CoroutineStart.UNDISPATCHED) { delay(maxWait) }
                        }
                    }
                    deadline?.cancel()
                }
            }
            if (buffer.isNotEmpty()) flush()
        }
}
