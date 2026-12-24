package strom

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext

/** Initializes shared state once per execution, after wiring and before this stage's workers start. */
public fun interface Stage {
    public suspend fun StageScope.initialize(): Work
}

/** The body shared by a stage's workers. Create it with [StageScope.work]. */
public class Work internal constructor(internal val block: suspend WorkerScope.() -> Unit)

// The DSL returns a Stage during wiring and a Work during initialization.
internal class WorkDefinition<T : Any>(private val path: String) {
    private var defined: T? = null

    @Synchronized
    fun define(value: T): T {
        require(defined == null) { "Stage $path defines work more than once. Use workers for parallelism." }
        defined = value
        return value
    }

    fun verify(result: T): T {
        require(defined == null || result === defined) { "Stage $path must return the result of work { ... }" }
        return result
    }
}

/** Resources registered here outlive all workers of this stage. */
public class StageScope internal constructor(path: String) : CleanupScope() {
    private val definition = WorkDefinition<Work>(path)

    internal suspend fun initialize(stage: Stage): Work = definition.verify(with(stage) { initialize() })

    public fun work(block: suspend WorkerScope.() -> Unit): Work = definition.define(Work(block))
}

/** Each worker has its own cleanup stack. */
public class WorkerScope internal constructor() : CleanupScope()

/** Cleanup operations for the current resource owner. */
@StromDsl
public class CleanupContext internal constructor(
    private val path: String,
    private val report: ExecutionReport,
    private val deferFatal: Boolean = false,
) {
    /**
     * Run [release] once. If it throws, record the failure in [ExecutionSnapshot.cleanupFailures]
     * and return so the callback can release the next resource. Fatal errors still follow the
     * enclosing callback's cancellation and propagation rules.
     */
    public suspend fun attempt(release: suspend () -> Unit) {
        try {
            release()
        } catch (failure: Throwable) {
            report.recordCleanup(path, failure, deferFatal)
        }
    }
}

@StromDsl
public sealed class CleanupScope {
    private var callbacks: MutableList<suspend CleanupContext.() -> Unit>? = mutableListOf()

    /**
     * Run after success, failure or cancellation, in reverse registration order.
     * Keep cleanup self-contained: release resources or log, without starting pipelines,
     * launching concurrent work, using pipeline channels or waiting on other stages.
     * You control timeouts and dispatchers. Execution waits for the callback to finish.
     * Avoid throwing; Strom records exceptions in [ExecutionSnapshot.cleanupFailures].
     */
    @Synchronized
    public fun onCleanup(callback: suspend CleanupContext.() -> Unit) {
        checkNotNull(callbacks) { "Cleanup has already started" }.add(callback)
    }

    internal suspend fun cleanup(path: String, report: ExecutionReport) {
        val stack = synchronized(this) { checkNotNull(callbacks).also { callbacks = null } }
        if (stack.isEmpty()) return
        val context = CleanupContext(path, report)
        for (callback in stack.asReversed()) {
            var reported = false
            try {
                withContext(NonCancellable) {
                    try {
                        context.callback()
                    } catch (error: Error) {
                        report.recordCleanup(path, error)
                        reported = true
                        throw error
                    }
                }
            } catch (failure: Throwable) {
                if (!reported) report.recordCleanup(path, failure)
            }
        }
    }
}
