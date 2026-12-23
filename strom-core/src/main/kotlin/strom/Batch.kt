package strom

/**
 * Each worker buffers independently and flushes its partial batch on normal input exhaustion.
 * [onDiscard] releases items still in the worker's buffer on failure or cancellation.
 * It follows the [CleanupScope.onCleanup] contract. Each failed discard is recorded separately.
 * Once a send starts, the output channel owns the batch, even if the send is cancelled.
 */
public class Batch<T>(
    private val input: Input<T>,
    private val output: Output<List<T>>,
    private val size: Int,
    private val onDiscard: (suspend (T) -> Unit)? = null,
) : Stage {
    init {
        require(size > 0)
    }

    override suspend fun StageScope.initialize(): Work = work {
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

        for (element in input) {
            buffer.add(element)
            if (buffer.size == size) flush()
        }
        if (buffer.isNotEmpty()) flush()
    }
}
