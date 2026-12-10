package com.egm.stellio.shared.support

import com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig
import com.github.tomakehurst.wiremock.junit5.WireMockExtension
import org.springframework.test.util.TestSocketUtils

val WIREMOCK_PORT: Int = TestSocketUtils.findAvailableTcpPort()

val WIREMOCK_URL = "http://localhost:$WIREMOCK_PORT"

/**
 * WireMock extension listening on [WIREMOCK_PORT], to register as a static field of a test class
 * (`@JvmField @RegisterExtension` in its companion object). As with `@WireMockTest`, the static DSL targets it.
 */
fun wireMockExtension(): WireMockExtension =
    WireMockExtension.newInstance()
        .options(wireMockConfig().port(WIREMOCK_PORT))
        .configureStaticDsl(true)
        .build()
