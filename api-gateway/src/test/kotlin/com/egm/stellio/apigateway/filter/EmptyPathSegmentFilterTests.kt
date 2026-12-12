package com.egm.stellio.apigateway.filter

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.mock.http.server.reactive.MockServerHttpRequest
import org.springframework.mock.web.server.MockServerWebExchange
import org.springframework.web.server.WebFilterChain
import reactor.core.publisher.Mono
import java.net.URI

class EmptyPathSegmentFilterTests {

    private val filter = EmptyPathSegmentFilter()

    @ParameterizedTest
    @ValueSource(
        strings = [
            "/ngsi-ld/v1/entities//attrs",
            "/ngsi-ld/v1/temporal/entities/urn:ngsi-ld:Vehicle:01/attrs//urn:ngsi-ld:Instance:01"
        ]
    )
    fun `filter should return a 400 if the path contains an empty segment`(path: String) {
        val exchange = patchExchange(path)
        var passedOn = false

        filter.filter(exchange, chain { passedOn = true }).block()

        assertEquals(HttpStatus.BAD_REQUEST, exchange.response.statusCode)
        assertTrue(exchange.response.bodyAsString.block()!!.contains("errors/BadRequestData"))
        assertEquals(false, passedOn)
    }

    @ParameterizedTest
    @ValueSource(
        strings = ["/ngsi-ld/v1/entities/", "/ngsi-ld/v1/temporal/entities/urn:ngsi-ld:Vehicle:01/attrs/speed"]
    )
    fun `filter should pass on a request without an empty segment`(path: String) {
        val exchange = patchExchange(path)
        var passedOn = false

        filter.filter(exchange, chain { passedOn = true }).block()

        assertNull(exchange.response.statusCode)
        assertTrue(passedOn)
    }

    // a raw URI, as building it from a String merges "//"
    private fun patchExchange(path: String): MockServerWebExchange =
        MockServerWebExchange.from(MockServerHttpRequest.method(HttpMethod.PATCH, URI("http://localhost$path")))

    private fun chain(onCall: () -> Unit): WebFilterChain =
        WebFilterChain {
            onCall()
            Mono.empty()
        }
}
