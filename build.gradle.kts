plugins {
    id("java")
    id("jacoco")
    id("maven-publish")
    id("com.diffplug.spotless") version "8.12.0"
}

group = "com.github.lukaszbudnik"
version = "1.1.0"

repositories {
    mavenCentral()
}

publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
        }
    }
    repositories {
        maven {
            name = "GitHubPackages"
            url = uri("https://maven.pkg.github.com/lukaszbudnik/pintor")
            credentials {
                username = project.findProperty("USERNAME") as String? ?: System.getenv("USERNAME")
                password = project.findProperty("TOKEN") as String? ?: System.getenv("TOKEN")
            }
        }
    }
}

// Enforce Java 25 LTS
java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

// Enforce Google Java Style (1.36.1: latest 1.x compatible with Spotless + Java 25 LTS)
spotless {
    java {
        googleJavaFormat("1.36.1")
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
    }
}

// Configure Jacoco (0.8.16: official Java 25-27 bytecode support)
jacoco {
    toolVersion = "0.8.16"
}

dependencies {
    val reactorVersion = "3.9.1"
    val mockitoVersion = "5.25.0"
    val junitVersion = "6.1.3"
    val slf4jVersion = "2.0.20"
    val logbackVersion = "1.6.10"

    implementation("org.slf4j:slf4j-api:$slf4jVersion")
    implementation("io.projectreactor:reactor-core:$reactorVersion")

    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.junit.jupiter:junit-jupiter:$junitVersion")
    testImplementation("org.mockito:mockito-core:$mockitoVersion")
    testImplementation("org.mockito:mockito-junit-jupiter:$mockitoVersion")
    testImplementation("ch.qos.logback:logback-classic:$logbackVersion")
    testImplementation("io.projectreactor:reactor-test:$reactorVersion")
}

tasks.test {
    useJUnitPlatform {
        excludeTags("performance")
    }
    // Generate Jacoco report after every test run
    finalizedBy(tasks.jacocoTestReport)
}

// Configure Jacoco test report
tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required = true
        html.required = true
        csv.required = false
    }
}

// Configure Jacoco coverage verification
tasks.jacocoTestCoverageVerification {
    violationRules {
        rule {
            limit {
                minimum = "0.80".toBigDecimal()
            }
        }
    }
}

// Run coverage verification as part of check
tasks.check {
    dependsOn(tasks.jacocoTestCoverageVerification)
}

// Performance test task - runs separately from unit tests
val testSourceSet = sourceSets.named("test")
tasks.register<Test>("performanceTest") {
    description = "Runs performance tests"
    group = "verification"

    testClassesDirs = testSourceSet.get().output.classesDirs
    classpath = testSourceSet.get().runtimeClasspath
    
    useJUnitPlatform {
        includeTags("performance")
    }
    
    // Give performance tests more memory and time
    maxHeapSize = "2g"
    
    // Show detailed output for performance tests
    testLogging {
        events("passed", "skipped", "failed", "standard_out", "standard_error")
        showStandardStreams = true
    }
    
    // Generate Jacoco report for performance tests too
    finalizedBy(tasks.jacocoTestReport)
}
