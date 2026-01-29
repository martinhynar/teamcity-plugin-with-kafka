rootProject.name = "teamcity-plugin-with-kafka"

pluginManagement {
    repositories {
        mavenLocal()
        gradlePluginPortal()
        maven(url = "https://plugins.gradle.org/m2/")
    }
}

dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.PREFER_SETTINGS

    repositories {
        maven(url = "https://packages.confluent.io/maven/")
        maven(url = "https://download.jetbrains.com/teamcity-repository/")
        mavenLocal()
        mavenCentral()
    }
}

include("teamcity-plugin-with-kafka-shared")
include("teamcity-plugin-with-kafka-agent")
include("teamcity-plugin-with-kafka-server")
