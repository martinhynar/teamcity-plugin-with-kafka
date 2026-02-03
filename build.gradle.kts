//import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar


buildscript {
    dependencies {
        classpath(libs.avro.tools)
        classpath(libs.avro.compiler)
    }
}

plugins {
    id("io.github.rodm.teamcity-base") version "1.5.6"
    id("io.github.rodm.teamcity-server") version "1.5.6"
//    id("io.github.rodm.teamcity-environments") version "1.5.6"
//    id("com.gradleup.shadow") version "9.3.1"
}

val pluginVersion by extra("1.1.0")
val teamcityVersion by extra("2025.11")
val teamcityVersionMajor = teamcityVersion.replace("(\\d+\\.\\d+)(\\.\\d+)?".toRegex(), "$1")

val javaVersion = 17
// Change the variable to something else if JAVA_HOME does not point to the correct JDK, should be the same major
//
// Also see https://www.jetbrains.com/help/teamcity/supported-platforms-and-environments.html
//val jdkHome: String = Objects.requireNonNull(System.getenv("JAVA_HOME"), "JAVA_HOME environmental variable is required")
val jdkHome: String = "/usr/bin/java"

group = "com.jetbrains.teamcity.plugins"
version = "${pluginVersion}-${teamcityVersionMajor}"
description = "Send build events to external systems via Kafka"

project("teamcity-plugin-with-kafka-shared") {
    apply(plugin = "java")

    val avroSchemaSourceDir = "src/main/schema"
    val avroSchemaGeneratedJavaDir = layout.buildDirectory.dir("generated/sources/main/schema")
    extensions.configure<JavaPluginExtension> {
        sourceSets {
            named("main") {
                java.srcDir(avroSchemaSourceDir)
                java.srcDir(avroSchemaGeneratedJavaDir.get().asFile)
            }
        }
    }
    val avroSchemas: FileTree = fileTree(avroSchemaSourceDir) {
        include("buildrecord.avsc", "record-key.avsc")
    }
    tasks.register<JavaExec>("customAvroCodeGeneration") {
        group = "code generation"
        description = "Generates Java sources from Avro schemas"

        // Inputs & outputs for incremental build
        inputs.dir(avroSchemaSourceDir)
        outputs.dir(avroSchemaGeneratedJavaDir)

        // Use version catalog for classpath
        classpath = configurations.detachedConfiguration(
            dependencies.create(libs.avro.tools.get())
        )

        mainClass.set("org.apache.avro.tool.Main")

        args(
            "compile",
            "-encoding", "UTF-8",
            "-string",
            "-fieldVisibility", "private",
            "-noSetters",
            "-nullSafeAnnotations",
            "schema",
            *avroSchemas.files.map { it.absolutePath }.toTypedArray(),
            avroSchemaGeneratedJavaDir.get().asFile.path
        )
    }

    // Make Java compilation depend on Avro generation
    tasks.withType<JavaCompile>().configureEach {
        dependsOn(tasks.named("customAvroCodeGeneration"))
    }

    dependencies {
        val implementation by configurations
        val testImplementation by configurations
        val testRuntimeOnly by configurations
        val compileOnly by configurations

        implementation(rootProject.libs.bundles.jackson)
        implementation(rootProject.libs.bundles.kafka)
        implementation(rootProject.libs.avro)
        compileOnly("org.jetbrains.teamcity:common:${teamcityVersion}")

        testImplementation(rootProject.libs.junit.jupiter)
        testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    }

    tasks.withType<Test> {
        useJUnitPlatform()
    }

    configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(javaVersion))
        }
    }
}

project("teamcity-plugin-with-kafka-agent") {
    apply(plugin = "java")
    apply(plugin = "io.github.rodm.teamcity-agent")
//    apply(plugin = "com.gradleup.shadow")

    dependencies {
        val provided by configurations
        val runtimeOnly by configurations
        val implementation by configurations
        val testImplementation by configurations
        val testRuntimeOnly by configurations

        provided("org.jetbrains.teamcity:agent-core:${teamcityVersion}")
        implementation(project(":teamcity-plugin-with-kafka-shared"))
        implementation(rootProject.libs.bundles.jackson)
        implementation(rootProject.libs.bundles.kafka)
        implementation(rootProject.libs.avro)

        testImplementation(rootProject.libs.junit.jupiter)
        testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    }

    tasks.withType<Test> {
        useJUnitPlatform()
    }

    configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(javaVersion))
        }
    }
//    tasks.named<ShadowJar>("shadowJar") {
//        archiveClassifier.set("") // replace normal jar
//
//        relocate(
//            "io.confluent.kafka.serializers",
//            "shadow.io.confluent.kafka.serializers"
//        )
//    }
//    tasks.named<Jar>("jar") {
//        enabled = false
//    }
//    tasks.named("agentPlugin") {
//        dependsOn("shadowJar")
//    }
    teamcity {
        agent {
            archiveName = "teamcity-plugin-with-kafka-agent.zip"
            descriptor {
                pluginDeployment {
                    useSeparateClassloader = true
                }
            }
        }
    }
}

project("teamcity-plugin-with-kafka-server") {
    apply(plugin = "java")
    apply(plugin = "io.github.rodm.teamcity-server")
    apply(plugin = "io.github.rodm.teamcity-environments")
//    apply(plugin = "com.gradleup.shadow")

    dependencies {
        val runtimeOnly by configurations
        val implementation by configurations
        val testImplementation by configurations
        val testRuntimeOnly by configurations

        implementation(project(":teamcity-plugin-with-kafka-shared"))
        implementation(rootProject.libs.bundles.jackson)
        implementation(rootProject.libs.bundles.kafka)
        implementation(rootProject.libs.avro)

        testImplementation(rootProject.libs.junit.jupiter)
        testRuntimeOnly("org.junit.platform:junit-platform-launcher")

        agent(project(path = ":teamcity-plugin-with-kafka-agent", configuration = "plugin"))
    }

// Enable JUnit 5
    tasks.withType<Test> {
        useJUnitPlatform()
    }

    configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(javaVersion))
        }
    }

//    tasks.named<ShadowJar>("shadowJar") {
//        archiveClassifier.set("") // replace normal jar
//
//        relocate(
//            "io.confluent.kafka.serializers",
//            "shadow.io.confluent.kafka.serializers"
//        )
//    }
//    tasks.named<Jar>("jar") {
//        enabled = false
//    }
//    tasks.named("serverPlugin") {
//        dependsOn("shadowJar")
//    }

    teamcity {
        version = rootProject.extra["teamcityVersion"] as String

        server {
            descriptor {
                name = "teamcity-plugin-with-kafka"
                displayName = "TeamCity Plugin with Kafka"
                version = rootProject.version as String?
                vendorName = "Example"
                vendorUrl = "https://example.com"
                description = "Provides additional information about build"
                email = "user@example.com"
                useSeparateClassloader = true
                allowRuntimeReload = true
            }
        }
    }
}
