package strom

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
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

/** A blueprint handle. Read its value in the declaring scope or a descendant during execution. */
public class Resource<T> internal constructor(
    internal val declaredIn: String,
    internal val create: suspend CleanupScope.() -> T,
)

internal class DagScope(parent: CleanupScope?) : CleanupScope(parent)

/** Resources registered here outlive all workers of this stage. */
public class StageScope internal constructor(path: String, parent: CleanupScope) : CleanupScope(parent) {
    private val definition = WorkDefinition<Work>(path)

    internal suspend fun initialize(stage: Stage): Work = definition.verify(with(stage) { initialize() })

    public fun work(block: suspend WorkerScope.() -> Unit): Work = definition.define(Work(block))
}

/** Each worker has its own cleanup stack. */
public class WorkerScope internal constructor(parent: StageScope) : CleanupScope(parent)

/** Cleanup operations for the current resource owner. */
@StromDsl
public class CleanupContext internal constructor(
    private val path: String,
    private val report: ExecutionReport,
    private val scope: CleanupScope,
    private val deferFatal: Boolean = false,
) {
    /** Channel cleanup has access to resources of the channel's owning DAG. */
    public val <T> Resource<T>.value: T get() = scope.resolve(this)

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
public sealed class CleanupScope(private val parent: CleanupScope?) {
    private var callbacks: MutableList<suspend CleanupContext.() -> Unit>? = mutableListOf()
    private var values: MutableMap<Resource<*>, Any?>? = null

    /** The instance initialized for this execution, shared with descendants. */
    public val <T> Resource<T>.value: T get() = resolve(this)

    internal suspend fun initializeResources(resources: List<Resource<*>>) {
        if (resources.isEmpty()) return
        val local = mutableMapOf<Resource<*>, Any?>()
        values = local
        for (resource in resources) {
            currentCoroutineContext().ensureActive()
            local[resource] = resource.create(this)
        }
    }

    @Suppress("UNCHECKED_CAST")
    internal fun <T> resolve(resource: Resource<T>): T {
        val local = values
        if (local != null && local.containsKey(resource)) return local[resource] as T
        return checkNotNull(parent) {
            "Resource declared in ${resource.declaredIn} is not initialized in this scope or its ancestors"
        }.resolve(resource)
    }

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
        val context = CleanupContext(path, report, this)
        for (callback in stack.asReversed()) {
            var reported = false
            val start = System.nanoTime()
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
            } finally {
                report.cleanupNanos.addAndGet(System.nanoTime() - start)
                report.callbacks.incrementAndGet()
            }
        }
        values = null
    }
}
