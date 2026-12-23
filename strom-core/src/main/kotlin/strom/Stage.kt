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

/** Hides the surrounding wiring and setup DSL inside cleanup callbacks. */
@StromDsl
public object CleanupContext

@StromDsl
public sealed class CleanupScope {
    private var callbacks: MutableList<suspend CleanupContext.() -> Unit>? = mutableListOf()

    /** Run after success, failure or cancellation, in reverse registration order. */
    @Synchronized
    public fun onCleanup(callback: suspend CleanupContext.() -> Unit) {
        checkNotNull(callbacks) { "Cleanup has already started" }.add(callback)
    }

    internal suspend fun cleanup(path: String, report: ExecutionReport) {
        val stack = synchronized(this) { checkNotNull(callbacks).also { callbacks = null } }
        for (callback in stack.asReversed()) {
            var fatal: Error? = null
            try {
                withContext(NonCancellable) {
                    try {
                        CleanupContext.callback()
                    } catch (error: Error) {
                        // Keep the original error before stack recovery copies it across withContext.
                        fatal = error
                        throw error
                    }
                }
            } catch (failure: Throwable) {
                report.recordCleanup(path, fatal ?: failure)
            }
        }
    }
}
