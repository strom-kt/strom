plugins {
    kotlin("jvm")
    application
}

dependencies {
    implementation(project(":strom-monitor"))
}

application { mainClass.set("example.MainKt") }
