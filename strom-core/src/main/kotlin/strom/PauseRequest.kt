package strom

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import java.util.concurrent.ConcurrentHashMap

// Each request has its own acknowledgements. A late wakeup cannot satisfy a later pause.
internal class PauseRequest(
    val caller: Job,
) {
    val parked = ConcurrentHashMap.newKeySet<Worker>()
    val changed = Channel<Unit>(Channel.CONFLATED)
    val released = CompletableDeferred<Unit>()

    suspend fun park(timer: Job? = null) {
        val context = currentCoroutineContext()
        context.ensureActive()
        if (context[TimedRead] != null) throw TimedRead.Paused(this)
        val worker = checkNotNull(context[Worker])
        if (!worker.canPark(context.job, timer)) {
            changed.close(IllegalStateException("Pause ${worker.path} from work itself after joining child coroutines"))
        } else {
            parked.add(worker)
            changed.trySend(Unit)
        }
        // Cancellation of the execution cancels the pause scope first. Keep cleanup out
        // of the caller's critical section until its finally block releases this request.
        withContext(NonCancellable) { released.await() }
        context.job.ensureActive()
    }
}
