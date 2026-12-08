import org.jetbrains.kotlin.gradle.ExperimentalWasmDsl

plugins {
    kotlin("multiplatform") version "2.3.20"
    kotlin("plugin.serialization") version "2.3.20"
    id("com.android.kotlin.multiplatform.library") version "9.0.1"
    id("com.android.application") version "9.0.1" apply false
}

group = "io.socket"
version = "0.1.0-SNAPSHOT"

repositories {
    google()
    mavenCentral()
}

kotlin {
    androidLibrary {
        namespace = "io.socket.kmp"
        compileSdk = 36
        minSdk = 24
    }
    jvm()
    js(IR) {
        browser()
        nodejs()
    }
    @OptIn(ExperimentalWasmDsl::class)
    wasmJs {
        browser()
        nodejs()
    }
    iosArm64()
    iosSimulatorArm64()

    sourceSets {
        commonMain.dependencies {
            api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
            api("org.jetbrains.kotlinx:kotlinx-serialization-json:1.11.0")
            api("io.ktor:ktor-client-core:3.6.0")
            implementation("io.ktor:ktor-client-websockets:3.6.0")
            implementation("io.ktor:ktor-client-engine-defaults:3.6.0")
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.11.0")
            implementation("io.ktor:ktor-client-mock:3.6.0")
        }
    }
}
