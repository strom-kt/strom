import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension

plugins {
    kotlin("jvm") version "2.3.21" apply false
}

subprojects {
    repositories { mavenCentral() }

    plugins.withId("org.jetbrains.kotlin.jvm") {
        extensions.configure<KotlinJvmProjectExtension> { jvmToolchain(17) }
        dependencies {
            add("testImplementation", "org.jetbrains.kotlinx:kotlinx-coroutines-test:1.10.2")
            add("testImplementation", kotlin("test-junit5"))
            add("testImplementation", platform("org.junit:junit-bom:5.14.4"))
            add("testRuntimeOnly", "org.junit.jupiter:junit-jupiter-engine")
            add("testRuntimeOnly", "org.junit.platform:junit-platform-launcher")
        }
        tasks.withType<Test>().configureEach { useJUnitPlatform() }
    }

    plugins.withId("maven-publish") {
        group = "io.github.fflechtmann"
        version = "0.1.0-SNAPSHOT"
        extensions.configure<PublishingExtension> {
            publications.create<MavenPublication>("library") { from(components["java"]) }
        }
    }
}
