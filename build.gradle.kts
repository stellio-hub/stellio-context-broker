import com.google.cloud.tools.jib.gradle.PlatformParameters
import io.gitlab.arturbosch.detekt.Detekt
import io.gitlab.arturbosch.detekt.DetektCreateBaselineTask
import io.spring.gradle.dependencymanagement.dsl.DependencyManagementExtension
import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension
import org.jetbrains.kotlin.gradle.dsl.KotlinVersion

buildscript {
    dependencies {
        classpath("com.google.cloud.tools:jib-layer-filter-extension-gradle:0.3.0")
    }
}

extra["springCloudVersion"] = "2025.1.6"

plugins {
    // https://docs.spring.io/spring-boot/docs/current/gradle-plugin/reference/htmlsingle/#reacting-to-other-plugins.java
    java
    // only apply the plugin in the subprojects requiring it because it expects a Spring Boot app
    // and the shared lib is obviously not one
    id("org.springframework.boot") version "4.1.4" apply false
    id("io.spring.dependency-management") version "1.1.7" apply false
    kotlin("jvm") version "2.3.21" apply false
    kotlin("plugin.spring") version "2.3.21" apply false
    id("com.google.cloud.tools.jib") version "3.5.4" apply false
    id("io.gitlab.arturbosch.detekt") version "1.23.8" apply false
    id("org.sonarqube") version "7.3.1.8318"
    jacoco
}

subprojects {
    repositories {
        mavenCentral()
        maven { url = uri("https://jitpack.io") }
    }

    apply(plugin = "org.jetbrains.kotlin.jvm")
    apply(plugin = "org.jetbrains.kotlin.plugin.spring")
    apply(plugin = "io.spring.dependency-management")
    apply(plugin = "io.gitlab.arturbosch.detekt")
    apply(plugin = "jacoco")

    java.sourceCompatibility = JavaVersion.VERSION_25

    the<DependencyManagementExtension>().apply {
        imports {
            mavenBom("org.springframework.cloud:spring-cloud-dependencies:${rootProject.property("springCloudVersion")}")
        }
    }

    dependencies {
        implementation("org.jetbrains.kotlin:kotlin-reflect")
        implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor")
        implementation("io.projectreactor.kotlin:reactor-kotlin-extensions")

        implementation("org.springframework.boot:spring-boot-starter-actuator")
        implementation("org.springframework.boot:spring-boot-starter-webflux")
        implementation("org.springframework.boot:spring-boot-starter-security-oauth2-resource-server")
        implementation("org.springframework.boot:spring-boot-starter-validation")

        implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
        implementation("io.opentelemetry.instrumentation:opentelemetry-logback-appender-1.0:2.28.1-alpha")

        implementation("org.springframework.boot:spring-boot-starter-kafka")

        implementation("tools.jackson.module:jackson-module-kotlin")

        implementation("com.apicatalog:titanium-json-ld:1.7.0")
        implementation("org.glassfish:jakarta.json:2.0.1")

        implementation("com.github.stellio-hub:json-merge:0.1.0")
        implementation("org.json:json:20260719")

        implementation("io.arrow-kt:arrow-fx-coroutines:2.2.3")

        implementation("org.locationtech.jts.io:jts-io-common:1.20.0")

        annotationProcessor("org.springframework.boot:spring-boot-configuration-processor")

        runtimeOnly("io.micrometer:micrometer-registry-otlp")

        testImplementation("org.springframework.boot:spring-boot-starter-webflux-test")
        testImplementation("org.springframework.boot:spring-boot-starter-webclient-test")
        testImplementation("org.springframework.boot:spring-boot-testcontainers")
        testImplementation("org.springframework.boot:spring-boot-starter-security-test")
        testImplementation("com.ninja-squad:springmockk:5.0.1")
        testImplementation("io.mockk:mockk:1.14.11")
        testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
        testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test")
    }

    configure<KotlinJvmProjectExtension> {
        compilerOptions {
            // https://kotlinlang.org/docs/whatsnew2020.html#data-class-copy-function-to-have-the-same-visibility-as-constructor
            // https://youtrack.jetbrains.com/issue/KT-73255
            freeCompilerArgs.addAll(
                "-Xjsr305=strict",
                "-Xconsistent-data-class-copy-visibility",
                "-Xannotation-default-target=param-property"
            )
            languageVersion.set(KotlinVersion.KOTLIN_2_3)
            apiVersion.set(KotlinVersion.KOTLIN_2_3)
            jvmTarget.set(JvmTarget.JVM_25)
        }
        jvmToolchain(25)
    }
    tasks.withType<Test> {
        environment("SPRING_PROFILES_ACTIVE", "test")
        useJUnitPlatform()
        testLogging {
            events("passed", "skipped", "failed")
        }
        jvmArgs("-Dmockk.junit.extension.checkUnnecessaryStub=true")
    }

    // see https://github.com/detekt/detekt/issues/6198
    configurations.matching { it.name == "detekt" }.all {
        resolutionStrategy.eachDependency {
            if (requested.group == "org.jetbrains.kotlin") {
                useVersion(io.gitlab.arturbosch.detekt.getSupportedKotlinVersion())
            }
        }
    }

    tasks.withType<Detekt>().configureEach {
        config.setFrom(files("$rootDir/config/detekt/detekt.yml"))
        buildUponDefaultConfig = true
        baseline.set(file("$projectDir/config/detekt/baseline.xml"))
        source("src/main/kotlin", "src/test/kotlin", "src/testFixtures/kotlin")
        // until detekt 2.0.0 is released (with Java 25 compatibility), stick to Java 21
        jvmTarget = "21"

        reports {
            xml.required.set(true)
            txt.required.set(false)
            html.required.set(true)
        }
    }
    tasks.withType<DetektCreateBaselineTask>().configureEach {
        config.setFrom(files("$rootDir/config/detekt/detekt.yml"))
        buildUponDefaultConfig.set(true)
        baseline.set(file("$projectDir/config/detekt/baseline.xml"))
        // until detekt 2.0.0 is released (with Java 25 compatibility), stick to Java 21
        jvmTarget = "21"
    }

    // see https://docs.gradle.org/current/userguide/jacoco_plugin.html for configuration instructions
    jacoco {
        toolVersion = "0.8.13"
    }
    tasks.test {
        finalizedBy(tasks.jacocoTestReport) // report is always generated after tests run
    }
    tasks.withType<JacocoReport> {
        dependsOn(tasks.test) // tests are required to run before generating the report
        reports {
            xml.required.set(true)
            html.required.set(true)
        }
    }

    tasks.withType<com.google.cloud.tools.jib.gradle.BuildImageTask>().configureEach {
        notCompatibleWithConfigurationCache("Jib does not support configuration cache")
    }

    project.ext.set("jibFromImage", "eclipse-temurin:25-jre-noble")
    project.ext.set(
        "jibFromPlatforms",
        listOf(
            PlatformParameters().apply {
                os = "linux"
                architecture = "arm64"
            },
            PlatformParameters().apply {
                os = "linux"
                architecture = "amd64"
            }
        )
    )
    project.ext.set("jibContainerCreationTime", "USE_CURRENT_TIMESTAMP")
    // non-blocking entropy source for SecureRandom (UUID generation), see docs/admin/performance.md
    project.ext.set("jibContainerJvmFlags", listOf("-Djava.security.egd=file:/dev/./urandom"))
    project.ext.set(
        "jibContainerLabels",
        mapOf(
            "maintainer" to "EGM",
            "org.opencontainers.image.authors" to "EGM",
            "org.opencontainers.image.documentation" to "https://stellio.readthedocs.io/",
            "org.opencontainers.image.vendor" to "EGM",
            "org.opencontainers.image.licenses" to "Apache-2.0",
            "org.opencontainers.image.title" to "Stellio context broker",
            "org.opencontainers.image.description" to
                """
                    Stellio is an NGSI-LD compliant context broker developed by EGM. 
                    NGSI-LD is an Open API and data model specification for context management published by ETSI.
                """.trimIndent(),
            "org.opencontainers.image.source" to "https://github.com/stellio-hub/stellio-context-broker",
            "com.java.version" to "${JavaVersion.VERSION_25}"
        )
    )
}

allprojects {
    group = "com.egm.stellio"
    version = "latest-dev"

    repositories {
        mavenCentral()
    }

    sonarqube {
        properties {
            property("sonar.projectKey", "stellio-hub_stellio-context-broker")
            property("sonar.organization", "stellio-hub")
            property("sonar.host.url", "https://sonarcloud.io")
        }
    }
}
