package com.egm.stellio.shared.support

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig
import org.junit.jupiter.api.extension.BeforeEachCallback
import org.junit.jupiter.api.extension.ExtensionContext

/**
 * WireMock server mocking external HTTP endpoints, shared by the test classes of a JVM. It is started once on a port
 * assigned by the OS and kept until the JVM stops: the port is known before Spring contexts are loaded (they are loaded
 * before beforeAll with the per-class lifecycle) and nothing else can take it between two test classes.
 */
private val wireMockServer = WireMockServer(wireMockConfig().dynamicPort()).apply {
    start()
    Runtime.getRuntime().addShutdownHook(Thread { stop() })
}

val WIREMOCK_PORT: Int = wireMockServer.port()

val WIREMOCK_URL = "http://localhost:$WIREMOCK_PORT"

/**
 * To register as a static field of the test classes using the WireMock server. As with `@WireMockTest`, the server
 * is reset and the static DSL targets it before each test.
 */
class WireMockServerExtension : BeforeEachCallback {
    override fun beforeEach(context: ExtensionContext) {
        wireMockServer.resetAll()
        WireMock.configureFor("localhost", WIREMOCK_PORT)
    }
}

fun wireMockExtension(): WireMockServerExtension = WireMockServerExtension()
