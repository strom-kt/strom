package strom

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext

/** Initializes shared state once per execution, after wiring and before this stage's workers start. */
public fun interface Stage {
    public suspend fun StageScope.initialize(): Work
}

/** The body shared by a stage's workers. Create it with [StageScope.work]. */
public class Work internal constructor(internal val block: suspend WorkerScope.() -> Unit)

/** Resources registered here outlive all workers of this stage. */
public class StageScope internal constructor() : CleanupScope() {
    public fun work(block: suspend WorkerScope.() -> Unit): Work = Work(block)
}

/** Each worker has its own cleanup stack. */
public class WorkerScope internal constructor() : CleanupScope()

@StromDsl
public sealed class CleanupScope {
    private var callbacks: MutableList<suspend () -> Unit>? = mutableListOf()

    /** Run after success, failure or cancellation, in reverse registration order. */
    @Synchronized
    public fun onCleanup(callback: suspend () -> Unit) {
        checkNotNull(callbacks) { "Cleanup has already started" }.add(callback)
    }

    internal suspend fun cleanup(path: String, report: ExecutionReport) {
        val stack = synchronized(this) { checkNotNull(callbacks).also { callbacks = null } }
        for (callback in stack.asReversed()) {
            try {
                withContext(NonCancellable) { callback() }
            } catch (failure: Throwable) {
                report.recordCleanup(path, failure)
                if (failure is Error) report.cancelExecution()
            }
        }
    }
}
