package com.egm.stellio.shared.web

import com.apicatalog.jsonld.JsonLdException
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.InternalErrorException
import com.egm.stellio.shared.model.InvalidRequestException
import com.egm.stellio.shared.model.JsonLdErrorApiResponse
import com.egm.stellio.shared.model.JsonParseApiException
import com.egm.stellio.shared.model.NotAcceptableException
import com.egm.stellio.shared.model.NotImplementedException
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.model.UnsupportedMediaTypeStatusApiException
import com.egm.stellio.shared.util.ErrorMessages.HttpRequest.UNKNOWN_PATH_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Json.JSON_PARSING_ERROR_MESSAGE
import jakarta.validation.ConstraintViolationException
import org.springframework.core.codec.CodecException
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.reactive.resource.NoResourceFoundException
import org.springframework.web.server.MethodNotAllowedException
import org.springframework.web.server.NotAcceptableStatusException
import org.springframework.web.server.UnsupportedMediaTypeStatusException
import tools.jackson.core.JacksonException

@RestControllerAdvice
class ExceptionHandler {

    @ExceptionHandler
    fun transformErrorResponse(throwable: Throwable): ResponseEntity<ProblemDetail> =
        when (val cause = throwable.cause ?: throwable) {
            is APIException -> cause.toErrorResponse()
            is JsonLdException ->
                JsonLdErrorApiResponse(cause.code().toString(), cause.message.orEmpty()).toErrorResponse()
            is JacksonException, is CodecException ->
                JsonParseApiException(cause.message ?: JSON_PARSING_ERROR_MESSAGE).toErrorResponse()
            is UnsupportedMediaTypeStatusException ->
                UnsupportedMediaTypeStatusApiException(cause.message)
                    .toErrorResponse()
            is NotAcceptableStatusException ->
                NotAcceptableException(cause.message).toErrorResponse()
            // unmapped paths fall through to the static resources handler, which raises this exception
            is NoResourceFoundException -> ResourceNotFoundException(UNKNOWN_PATH_MESSAGE).toErrorResponse()
            is MethodNotAllowedException -> cause.toErrorResponse()
            is ConstraintViolationException -> {
                val message = cause.constraintViolations.joinToString(". ") { it.message }
                if (cause.constraintViolations.flatMap { it.propertyPath }
                        .any { it.name == HttpStatus.NOT_IMPLEMENTED.name }
                )
                    NotImplementedException(message).toErrorResponse()
                else
                    InvalidRequestException(message).toErrorResponse()
            }

            else -> InternalErrorException("$cause").toErrorResponse()
        }

    // Spring serves HEAD for every GET mapping but does not list it in supportedMethods
    private fun MethodNotAllowedException.toErrorResponse(): ResponseEntity<ProblemDetail> {
        val allowedMethods = supportedMethods.let { if (HttpMethod.GET in it) it + HttpMethod.HEAD else it }
        return ResponseEntity.status(HttpStatus.METHOD_NOT_ALLOWED)
            .headers { it.allow = allowedMethods }
            .body(body)
    }
}
