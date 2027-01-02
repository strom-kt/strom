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
public class Work internal constructor(
    internal val block: suspend WorkerScope.() -> Unit,
)

// The DSL returns a Stage during wiring and a Work during initialization.
internal class WorkDefinition<T : Any>(
    private val path: StromPath,
) {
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
    internal val declaredIn: StromPath,
    internal val create: suspend CleanupScope.() -> T,
)

internal class DagScope(
    parent: CleanupScope?,
) : CleanupScope(parent)

// Keep increments allocation-free and read both counts under the same lock.
internal class StageProgress {
    private var current = 0L
    private var total: Long? = null
    private var reported = false

    @Synchronized fun setTotal(total: Long) {
        require(total >= 0) { "Progress total must be nonnegative" }
        this.total = total
        reported = true
    }

    @Synchronized fun add(increment: Long) {
        require(increment >= 0) { "Progress increment must be nonnegative" }
        current = Math.addExact(current, increment)
        reported = true
    }

    @Synchronized fun snapshot(): Progress? = if (reported) Progress(current, total) else null
}

/** Resources registered here outlive all workers of this stage. */
public class StageScope internal constructor(
    path: StromPath,
    parent: CleanupScope,
    private val progress: StageProgress,
) : CleanupScope(parent) {
    private val definition = WorkDefinition<Work>(path)

    /**
     * Set or revise the nonnegative total for this stage execution without changing the count.
     * The count may exceed [total] if the estimate was low.
     */
    public fun setProgressTotal(total: Long): Unit = progress.setTotal(total)

    /** Atomically advance this stage's shared count by a nonnegative amount, even without a total. */
    public fun addProgress(increment: Long = 1L): Unit = progress.add(increment)

    internal suspend fun initialize(stage: Stage): Work = definition.verify(with(stage) { initialize() })

    /** Runs [block] once per worker. State captured here during stage initialization is shared by those workers. */
    public fun work(block: suspend WorkerScope.() -> Unit): Work = definition.define(Work(block))
}

/** Each worker has its own cleanup stack. */
public class WorkerScope internal constructor(
    private val stage: StageScope,
    private val worker: Worker,
) : CleanupScope(stage) {
    /**
     * Cooperate with [DagExecution.withPaused] at a safe boundary, e.g. between source records.
     * Call directly in `work` after joining children and updating state. Sends do not pause.
     * An in-memory resume continues here; this does not persist the coroutine or its locals.
     */
    public suspend fun pauseIfRequested() {
        val context = currentCoroutineContext()
        context.ensureActive()
        check(context[Worker] === worker && worker.canUsePortsOf(worker.stage.plan)) { "Pause only inside the owning worker" }
        worker.report.pause
            .get()
            ?.park()
    }

    /** Set or revise the nonnegative total for all workers without resetting their shared count. */
    public fun setProgressTotal(total: Long): Unit = stage.setProgressTotal(total)

    /**
     * Atomically advance the shared count by [increment] (default 1). No total is required.
     * @throws IllegalArgumentException if [increment] is negative.
     * @throws ArithmeticException if the result exceeds [Long.MAX_VALUE].
     */
    public fun addProgress(increment: Long = 1L): Unit = stage.addProgress(increment)
}

/** Cleanup operations for the current resource owner. */
@StromDsl
public class CleanupContext internal constructor(
    private val path: StromPath,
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
public sealed class CleanupScope(
    private val parent: CleanupScope?,
) {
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
            "Resource declared in ${resource.declaredIn.format(includeTypes = true)} is not initialized in this scope or its ancestors"
        }.resolve(resource)
    }

    /**
     * Run after success, failure or cancellation, in reverse registration order.
     * Keep cleanup self-contained: release resources or log, without starting pipelines,
     * launching concurrent work, using pipeline channels or waiting on other stages.
     * Execution waits for the callback in [NonCancellable]. You control timeouts and dispatchers.
     * Ordinary exceptions appear in [ExecutionSnapshot.cleanupFailures] without failing the run.
     * A JVM [Error] cancels remaining work. Strom still attempts the remaining callbacks.
     */
    @Synchronized
    public fun onCleanup(callback: suspend CleanupContext.() -> Unit) {
        checkNotNull(callbacks) { "Cleanup has already started" }.add(callback)
    }

    internal suspend fun cleanup(
        path: StromPath,
        report: ExecutionReport,
    ) {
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
