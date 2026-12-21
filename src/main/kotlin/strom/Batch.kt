package strom

/** A single-worker stage. Only normal input exhaustion flushes a partial batch. */
class Batch<T>(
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
