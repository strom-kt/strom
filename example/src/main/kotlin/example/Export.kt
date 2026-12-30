package example

import kotlinx.coroutines.coroutineScope
import strom.Batch
import strom.DagExecution
import strom.ExecutionRegistry
import strom.Input
import strom.Output
import strom.Resource
import strom.Stage
import strom.dag
import java.nio.file.Path
import kotlin.io.path.bufferedReader
import kotlin.io.path.bufferedWriter
import kotlin.io.path.createTempDirectory
import kotlin.io.path.deleteExisting
import kotlin.io.path.name
import kotlin.io.path.writeLines

data class Line(
    val source: String,
    val text: String,
)

data class Request(
    val source: String,
    val id: Int,
)

data class Product(
    val id: Int,
    val name: String,
)

class Export(
    private val inputs: List<Path>,
    private val cache: Map<Int, String>,
    fetch: suspend (List<Int>) -> Map<Int, String>,
    private val upload: suspend (Path) -> Unit,
    private val fetchWorkers: Int = 2,
    private val uploadWorkers: Int = 2,
) {
    private val productFetcher = ProductFetcher(fetch)

    suspend fun run(
        directory: Path,
        registry: ExecutionRegistry? = null,
        onStart: (DagExecution) -> Unit = {},
    ) {
        coroutineScope {
            val execution = pipeline(directory).start(this, registry)
            onStart(execution)
            val snapshot = execution.await()
            check(snapshot.cleanupFailures.count == 0L) { snapshot.cleanupFailures.toString() }
        }
    }

    private fun pipeline(directory: Path) =
        dag("catalog") {
            val workspace = resource {
                val staging = createTempDirectory(directory, "staging-")
                onCleanup {
                    check(staging.toFile().deleteRecursively()) {
                        "Could not remove staging directory $staging"
                    }
                }
                staging
            }
            val linesChannel = channel<Line>("lines", 8)
            val requestsChannel = channel<Request>("requests", 8)
            val productsChannel = channel<Product>("products", 8)
            val errorsChannel = channel<String>("errors", 8)
            val filesChannel = channel<Path>("files", 2)

            stage("read") {
                readFiles(lines = to(linesChannel))
            }
            stage("parse") {
                parse(lines = from(linesChannel), requests = to(requestsChannel), errors = to(errorsChannel))
            }
            dag("resolve") {
                val missesChannel = channel<Request>("misses", 4)
                val batchesChannel = channel<List<Request>>("batches", 2)
                stage("lookup") {
                    lookup(requests = from(requestsChannel), hits = to(productsChannel), misses = to(missesChannel))
                }
                stage("batch") {
                    Batch(from(missesChannel), to(batchesChannel), size = 4)
                }
                stage("fetch", workers = fetchWorkers) {
                    productFetcher.downloadProductNames(
                        batches = from(batchesChannel),
                        products = to(productsChannel),
                        errors = to(errorsChannel),
                    )
                }
            }
            stage("partition") {
                partition(products = from(productsChannel), workspace = workspace, files = to(filesChannel))
            }
            stage("report") {
                report(errors = from(errorsChannel), workspace = workspace, files = to(filesChannel))
            }
            stage("upload", workers = uploadWorkers) {
                val files = from(filesChannel)
                work {
                    for (file in files) {
                        upload(file)
                        file.deleteExisting()
                    }
                }
            }
        }

    private fun readFiles(lines: Output<Line>) =
        Stage {
            setProgressTotal(inputs.size.toLong())
            work {
                for (file in inputs) {
                    file.bufferedReader().use { reader ->
                        var number = 0
                        while (true) {
                            val text = reader.readLine() ?: break
                            lines.send(Line("${file.name}:${++number}", text))
                        }
                    }
                    addProgress()
                }
            }
        }

    private fun parse(
        lines: Input<Line>,
        requests: Output<Request>,
        errors: Output<String>,
    ) = Stage {
        work {
            for (line in lines) {
                val id = line.text.toIntOrNull()
                if (id == null || id <= 0) {
                    val error = "${line.source} parse: invalid ID ${line.text}"
                    errors.send(error)
                } else {
                    requests.send(Request(line.source, id))
                }
            }
        }
    }

    private fun lookup(
        requests: Input<Request>,
        hits: Output<Product>,
        misses: Output<Request>,
    ) = Stage {
        work {
            for (request in requests) {
                val name = cache[request.id]
                if (name == null) {
                    misses.send(request)
                } else {
                    hits.send(Product(request.id, name))
                }
            }
        }
    }

    private fun partition(
        products: Input<Product>,
        workspace: Resource<Path>,
        files: Output<Path>,
    ) = Stage {
        work {
            val rows = mutableListOf<String>()
            var part = 0

            suspend fun flush() {
                val file = workspace.value.resolve("part-${++part}.tsv")
                file.writeLines(rows)
                rows.clear()
                files.send(file)
            }
            for (product in products) {
                rows.add("${product.id}\t${product.name}")
                if (rows.size == 5) {
                    flush()
                }
            }
            if (rows.isNotEmpty()) {
                flush()
            }
        }
    }

    private fun report(
        errors: Input<String>,
        workspace: Resource<Path>,
        files: Output<Path>,
    ) = Stage {
        work {
            val file = workspace.value.resolve("errors.log")
            file.bufferedWriter().use { writer ->
                for (error in errors) {
                    writer.appendLine(error)
                }
            }
            files.send(file)
        }
    }
}

class ProductFetcher(
    private val fetch: suspend (List<Int>) -> Map<Int, String>,
) {
    fun downloadProductNames(
        batches: Input<List<Request>>,
        products: Output<Product>,
        errors: Output<String>,
    ) = Stage {
        work {
            for (batch in batches) {
                val names = fetch(batch.map(Request::id))
                for (request in batch) {
                    val name = names[request.id]
                    if (name == null) {
                        val error = "${request.source} fetch: unknown ID ${request.id}"
                        errors.send(error)
                    } else {
                        val product = Product(request.id, name)
                        products.send(product)
                    }
                }
            }
        }
    }
}
