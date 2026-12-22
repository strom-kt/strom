plugins {
    kotlin("jvm")
    `java-library`
    `maven-publish`
}

kotlin { explicitApi() }

dependencies {
    api(project(":strom-core"))
    api("io.micrometer:micrometer-core:1.18.1")
}
