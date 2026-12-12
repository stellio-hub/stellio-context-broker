package com.egm.stellio.shared.config

import com.egm.stellio.shared.util.ErrorMessages.HttpRequest.EMPTY_PATH_SEGMENT_MESSAGE
import com.egm.stellio.shared.util.assertJsonPayloadsAreEqual
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.mock.http.server.reactive.MockServerHttpRequest
import org.springframework.mock.web.server.MockServerWebExchange
import org.springframework.web.server.WebFilterChain
import reactor.core.publisher.Mono
import java.net.URI

class TrailingSlashRedirectFilterTests {

    private val filter = TrailingSlashRedirectFilter()

    @ParameterizedTest
    @ValueSource(
        strings = [
            "/ngsi-ld/v1/entities//attrs",
            "/ngsi-ld/v1/temporal/entities/urn:ngsi-ld:Vehicle:01/attrs//urn:ngsi-ld:Instance:01",
            "/ngsi-ld/v1/entities//attrs/speed/"
        ]
    )
    fun `filter should return a 400 if the path contains an empty segment`(path: String) {
        val exchange = patchExchange(path)

        filter.filter(exchange) { error("request should not be passed on") }.block()

        assertEquals(HttpStatus.BAD_REQUEST, exchange.response.statusCode)
        assertJsonPayloadsAreEqual(
            """
            {
                "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                "title": "$EMPTY_PATH_SEGMENT_MESSAGE",
                "status": 400
            }
            """.trimIndent(),
            exchange.response.bodyAsString.block()!!
        )
    }

    @ParameterizedTest
    @ValueSource(
        strings = ["/ngsi-ld/v1/entities/", "/ngsi-ld/v1/temporal/entities/urn:ngsi-ld:Vehicle:01/attrs/speed/"]
    )
    fun `filter should strip the trailing slash and pass the request on`(path: String) {
        val exchange = patchExchange(path)
        var forwardedPath: String? = null
        val chain = WebFilterChain {
            forwardedPath = it.request.path.value()
            Mono.empty()
        }

        filter.filter(exchange, chain).block()

        assertNull(exchange.response.statusCode)
        assertEquals(path.removeSuffix("/"), forwardedPath)
    }

    // a raw URI, as building it from a String merges "//"
    private fun patchExchange(path: String): MockServerWebExchange =
        MockServerWebExchange.from(MockServerHttpRequest.method(HttpMethod.PATCH, URI("http://localhost$path")))
}
