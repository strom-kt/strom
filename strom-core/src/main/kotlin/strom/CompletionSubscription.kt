package strom

import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ChannelIterator
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

public class SubscriptionOverflowException(
    public val consumer: String,
    public val capacity: Int,
) : IllegalStateException("Event consumer $consumer exceeded its queue capacity of $capacity")

public class ConsumerShutdownTimeoutException(
    public val consumer: String,
    public val timeout: Duration,
    public val discarded: Int,
) : IllegalStateException("Event consumer $consumer hit shutdown timeout $timeout; $discarded queued events discarded")

/** Read with one application-owned coroutine. Closing stops new events but allows draining. */
public class CompletionSubscription internal constructor(
    public val name: String,
    private val capacity: Int,
    private val unsubscribe: (CompletionSubscription) -> Unit,
) : AutoCloseable {
    private val events = Channel<ExecutionSnapshot>(capacity)

    public operator fun iterator(): ChannelIterator<ExecutionSnapshot> = events.iterator()

    // A concurrent close or offer must not overtake an overflow and hide its cause.
    @Synchronized internal fun offer(snapshot: ExecutionSnapshot) {
        val result = events.trySend(snapshot)
        if (result.isFailure && !result.isClosed) {
            unsubscribe(this)
            events.close(SubscriptionOverflowException(name, capacity))
        }
    }

    @Synchronized public override fun close() {
        unsubscribe(this)
        events.close()
    }

    /**
     * Stop delivery and wait for the reader. Only events still in the queue count as discarded.
     * @throws ConsumerShutdownTimeoutException if the reader exceeds [timeout].
     * @throws IllegalStateException if the reader exits early with queued events. The message includes the discarded count.
     */
    public suspend fun shutdown(
        reader: Job,
        timeout: Duration = 1.seconds,
    ) {
        require(timeout.isPositive() && timeout.isFinite()) { "Shutdown timeout must be positive and finite" }
        close()
        val timedOut = withContext(NonCancellable) {
            withTimeoutOrNull(timeout) { reader.join() } == null
        }
        if (timedOut) reader.cancel()
        var discarded = 0
        while (events.tryReceive().isSuccess) discarded++
        currentCoroutineContext().ensureActive()
        if (timedOut) throw ConsumerShutdownTimeoutException(name, timeout, discarded)
        check(discarded == 0) { "Event consumer $name stopped early; $discarded queued events discarded" }
    }
}
