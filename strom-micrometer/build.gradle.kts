plugins {
    kotlin("jvm")
    `java-library`
    id("org.jetbrains.dokka")
    id("com.vanniktech.maven.publish")
}

kotlin { explicitApi() }

mavenPublishing.pom {
    name.set("Strom Micrometer")
    description.set("Report Strom pipeline, stage and channel metrics through Micrometer.")
}

dependencies {
    api(project(":strom-core"))
    api("io.micrometer:micrometer-core:1.18.1")
}
