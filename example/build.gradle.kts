plugins {
    kotlin("jvm")
    application
}

dependencies {
    implementation(project(":strom-core"))
}

application { mainClass.set("example.MainKt") }
