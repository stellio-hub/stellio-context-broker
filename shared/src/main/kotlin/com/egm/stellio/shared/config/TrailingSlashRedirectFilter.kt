package com.egm.stellio.shared.config

import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.STATUS_PROPERTY
import com.egm.stellio.shared.model.TITLE_PROPERTY
import com.egm.stellio.shared.model.TYPE_PROPERTY
import com.egm.stellio.shared.util.ErrorMessages.HttpRequest.EMPTY_PATH_SEGMENT_MESSAGE
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.server.reactive.ServerHttpRequest
import org.springframework.stereotype.Component
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.WebFilter
import org.springframework.web.server.WebFilterChain
import reactor.core.publisher.Mono

@Component
class TrailingSlashRedirectFilter : WebFilter {

    override fun filter(exchange: ServerWebExchange, chain: WebFilterChain): Mono<Void> {
        val request: ServerHttpRequest = exchange.request
        val path: String = request.path.value()
        // An empty segment inside the path is an empty identifier (RFC 3986 keeps it): answer 400 here, as no handler
        // can match it. The api-gateway does the same check, as it merges "//" before forwarding a request.
        if (path.removeSuffix("/").contains("//"))
            return exchange.writeEmptyPathSegmentError()
        if (path.endsWith("/")) {
            val newPath = path.removeSuffix("/")
            val newRequest: ServerHttpRequest = request.mutate().path(newPath).build()
            return chain.filter(exchange.mutate().request(newRequest).build())
        }
        return chain.filter(exchange)
    }

    private fun ServerWebExchange.writeEmptyPathSegmentError(): Mono<Void> {
        response.statusCode = HttpStatus.BAD_REQUEST
        response.headers.contentType = MediaType.APPLICATION_JSON
        val error = BadRequestDataException(EMPTY_PATH_SEGMENT_MESSAGE)
        val body = serializeObject(
            mapOf(
                TYPE_PROPERTY to error.type,
                TITLE_PROPERTY to error.message,
                STATUS_PROPERTY to error.status.value()
            )
        )
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body.toByteArray())))
    }
}
