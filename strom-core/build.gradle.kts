plugins {
    kotlin("jvm")
    `java-library`
    id("org.jetbrains.dokka")
    id("com.vanniktech.maven.publish")
}

kotlin { explicitApi() }

mavenPublishing.pom {
    name.set("Strom Core")
    description.set("Run I/O pipelines with Kotlin coroutines, bounded channels and execution snapshots.")
}

dependencies {
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
}
