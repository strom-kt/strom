import com.vanniktech.maven.publish.MavenPublishBaseExtension
import org.gradle.jvm.tasks.Jar
import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension
import org.jetbrains.kotlin.gradle.dsl.abi.AbiValidationExtension
import org.jetbrains.kotlin.gradle.dsl.abi.ExperimentalAbiValidation

plugins {
    base
    id("org.jlleitschuh.gradle.ktlint") version "15.0.1"
    kotlin("jvm") version "2.3.21" apply false
    id("org.jetbrains.dokka") version "2.3.1" apply false
    id("com.vanniktech.maven.publish") version "0.37.0" apply false
}

allprojects {
    repositories { mavenCentral() }
    apply(plugin = "org.jlleitschuh.gradle.ktlint")
    ktlint { version.set("1.8.0") }
}

subprojects {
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

        val tests = extensions.getByType<SourceSetContainer>().named("test")
        val toolchains = extensions.getByType<JavaToolchainService>()
        for (jdk in listOf(21, 25)) {
            tasks.register<Test>("testJdk$jdk") {
                group = "verification"
                description = "Runs the Java 17 test binaries on JDK $jdk."
                testClassesDirs = tests.get().output.classesDirs
                classpath = tests.get().runtimeClasspath
                javaLauncher.set(toolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(jdk)) })
            }
        }
    }

    plugins.withId("com.vanniktech.maven.publish") {
        @OptIn(ExperimentalAbiValidation::class)
        extensions.configure<KotlinJvmProjectExtension> {
            extensions.configure<AbiValidationExtension> { enabled.set(true) }
        }
        group = "io.github.strom-kt"
        version = providers.gradleProperty("releaseVersion").getOrElse("0.6.0-SNAPSHOT")
        extensions.configure<MavenPublishBaseExtension> {
            publishToMavenCentral(automaticRelease = false)
            signAllPublications()
            pom {
                url.set("https://github.com/strom-kt/strom")
                licenses {
                    license {
                        name.set("MIT License")
                        url.set("https://opensource.org/license/mit")
                    }
                }
                developers {
                    developer {
                        id.set("fabian-flechtmann")
                        name.set("Fabian Flechtmann")
                        url.set("https://github.com/fabian-flechtmann")
                    }
                }
                scm {
                    url.set("https://github.com/strom-kt/strom")
                    connection.set("scm:git:https://github.com/strom-kt/strom.git")
                    developerConnection.set("scm:git:ssh://git@github.com/strom-kt/strom.git")
                }
            }
        }
        extensions.configure<PublishingExtension> {
            repositories.maven {
                name = "preview"
                url = rootProject.layout.buildDirectory
                    .dir("preview")
                    .get()
                    .asFile
                    .toURI()
            }
        }
        tasks.withType<Jar>().configureEach { from(rootProject.file("LICENSE")) { into("META-INF") } }
    }
}
