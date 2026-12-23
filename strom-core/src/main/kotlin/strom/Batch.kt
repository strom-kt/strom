package strom

/**
 * Each worker buffers independently and flushes its partial batch on normal input exhaustion.
 * Use values that require no individual cleanup. On cancellation, items still in the worker's
 * buffer belong to neither channel, so neither channel calls `onUndelivered` for them.
 */
public class Batch<T>(
    private val input: Input<T>,
    private val output: Output<List<T>>,
    private val size: Int,
) : Stage {
    init {
        require(size > 0)
    }

    override suspend fun run() {
        var buffer = mutableListOf<T>()
        for (element in input) {
            buffer.add(element)
            if (buffer.size == size) {
                output.send(buffer)
                buffer = mutableListOf()
            }
        }
        if (buffer.isNotEmpty()) output.send(buffer)
    }
}
