plugins {
    kotlin("jvm")
    `java-library`
    id("org.jetbrains.dokka")
    id("com.vanniktech.maven.publish")
}

kotlin { explicitApi() }

mavenPublishing.pom {
    name.set("Strom Monitor")
    description.set("Inspect Strom blueprints and live executions in a local browser.")
}

val mermaid by configurations.creating {
    isCanBeConsumed = false
    isTransitive = false
}

dependencies {
    api(project(":strom-core"))
    implementation("com.google.code.gson:gson:2.13.2")
    mermaid("org.webjars.npm:mermaid:11.17.2")
}

tasks.processResources {
    from(mermaid.elements.map { zipTree(it.single().asFile) }) {
        include("**/dist/mermaid.min.js", "**/mermaid/*/LICENSE")
        eachFile { path = "strom/monitor/$name" }
        includeEmptyDirs = false
    }
}
