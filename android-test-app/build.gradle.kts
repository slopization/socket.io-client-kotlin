plugins {
    id("com.android.application")
}

repositories {
    google()
    mavenCentral()
}

configurations.configureEach {
    exclude(group = "io.ktor", module = "ktor-client-engine-defaults")
    exclude(group = "io.ktor", module = "ktor-client-engine-defaults-jvm")
    exclude(group = "io.ktor", module = "ktor-client-okhttp")
    exclude(group = "io.ktor", module = "ktor-client-okhttp-jvm")
}

android {
    namespace = "io.socket.kmp.testapp"
    compileSdk = 36

    defaultConfig {
        applicationId = "io.socket.kmp.testapp"
        minSdk = 24
        targetSdk = 36
        versionCode = 1
        versionName = "1.0"
    }
}

dependencies {
    implementation(project(":"))
    implementation("io.ktor:ktor-client-cio:3.6.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.11.0")
}
