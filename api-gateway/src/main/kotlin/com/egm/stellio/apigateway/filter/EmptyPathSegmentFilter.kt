package com.egm.stellio.apigateway.filter

import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilter
import org.springframework.web.server.WebFilterChain
import reactor.core.publisher.Mono

/**
 * The gateway merges "//" when forwarding a request, so an empty identifier inside the path would reach the services
 * as another resource. Reject it here, as the services do (see TrailingSlashRedirectFilter in shared).
 */
@Component
class EmptyPathSegmentFilter : WebFilter {

    override fun filter(exchange: ServerWebExchange, chain: WebFilterChain): Mono<Void> {
        if (!exchange.request.path.value().removeSuffix("/").contains("//"))
            return chain.filter(exchange)

        val response = exchange.response
        response.statusCode = HttpStatus.BAD_REQUEST
        response.headers.contentType = MediaType.APPLICATION_JSON
        return response.writeWith(Mono.just(response.bufferFactory().wrap(ERROR_BODY.toByteArray())))
    }

    companion object {
        private val ERROR_BODY =
            """
            {
                "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                "title": "The request path contains an empty identifier",
                "status": 400
            }
            """.trimIndent()
    }
}
