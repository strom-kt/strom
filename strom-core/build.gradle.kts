plugins {
    kotlin("jvm")
    `java-library`
    `maven-publish`
}

kotlin { explicitApi() }

dependencies {
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
}
