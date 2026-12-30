package com.egm.stellio.shared.model

import com.apicatalog.jsonld.JsonLdException
import com.apicatalog.jsonld.JsonLdException.ErrorCode
import com.apicatalog.jsonld.loader.LoaderException
import com.egm.stellio.shared.util.ErrorMessages.Csr.CONTEXT_SOURCE_BADLY_FORMED_ERROR_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Csr.CONTEXT_SOURCE_DEFAULT_ERROR_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.JsonLd.UNABLE_TO_LOAD_REMOTE_CONTEXT_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.JsonLd.UNEXPECTED_ERROR_PARSING_PAYLOAD_MESSAGE
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.toUri
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import tools.jackson.core.JacksonException
import java.net.URI

const val TYPE_PROPERTY = "type"
const val TITLE_PROPERTY = "title"
const val STATUS_PROPERTY = "status"
const val DETAIL_PROPERTY = "detail"

sealed class APIException(
    open val type: URI,
    open val status: HttpStatus,
    override val message: String,
    open val detail: String? = null,
    open val location: URI? = null
) : Exception(message) {

    fun toProblemDetail(): ProblemDetail = ProblemDetail.forStatusAndDetail(status, this.detail).also {
        it.title = this.message
        it.type = this.type
    }
    fun toErrorResponse(): ResponseEntity<ProblemDetail> = toProblemDetail().toErrorResponse(location)

    companion object {
        val logger: Logger = LoggerFactory.getLogger(APIException::class.java)
    }
}

fun ProblemDetail.toErrorResponse(location: URI? = null): ResponseEntity<ProblemDetail> {
    APIException.logger.info("Returning error ${this.type} (${this.title})")
    return ResponseEntity.status(this.status)
        .contentType(MediaType.APPLICATION_JSON)
        .apply { location?.let { location(it) } }
        .body(this)
}

data class ContextSourceException(
    override val type: URI,
    override val status: HttpStatus,
    val title: String,
    override val detail: String
) : APIException(
    type = type,
    status = status,
    message = title,
    detail = detail,
) {
    companion object {
        fun fromResponse(response: String): ContextSourceException =
            kotlin.runCatching {
                val responseMap = response.deserializeAsMap()
                // mandatory
                val type = responseMap[TYPE_PROPERTY].toString().toUri()
                val title = responseMap[TITLE_PROPERTY]!!.toString()

                // optional
                val status = responseMap[STATUS_PROPERTY]?.let { HttpStatus.valueOf(it as Int) }
                val detail = responseMap[DETAIL_PROPERTY]?.toString()

                ContextSourceException(
                    type = type,
                    status = status ?: HttpStatus.BAD_GATEWAY,
                    title = title,
                    detail = detail ?: CONTEXT_SOURCE_DEFAULT_ERROR_MESSAGE
                )
            }.fold({ it }, {
                ContextSourceException(
                    ErrorType.BAD_GATEWAY.type,
                    HttpStatus.BAD_GATEWAY,
                    CONTEXT_SOURCE_BADLY_FORMED_ERROR_MESSAGE,
                    response
                )
            })
    }
}

data class ConflictException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.CONFLICT.type,
    HttpStatus.CONFLICT,
    message,
    detail
)

data class GatewayTimeoutException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.GATEWAY_TIMEOUT.type,
    HttpStatus.GATEWAY_TIMEOUT,
    message,
    detail
)

data class BadGatewayException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.BAD_GATEWAY.type,
    HttpStatus.BAD_GATEWAY,
    message,
    detail
)

data class AlreadyExistsException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.ALREADY_EXISTS.type,
    HttpStatus.CONFLICT,
    message,
    detail
)

data class SeeOtherException(
    override val message: String,
    override val detail: String? = null,
    override val location: URI,
) : APIException(
    ErrorType.CONFLICT.type,
    HttpStatus.SEE_OTHER,
    message,
    detail,
    location
)

data class InvalidRequestException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.INVALID_REQUEST.type,
    HttpStatus.BAD_REQUEST,
    message,
    detail
)

data class BadRequestDataException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.BAD_REQUEST_DATA.type,
    HttpStatus.BAD_REQUEST,
    message,
    detail
)

data class OperationNotSupportedException(override val message: String, override val detail: String? = null) :
    APIException(
        ErrorType.OPERATION_NOT_SUPPORTED.type,
        HttpStatus.BAD_REQUEST,
        message,
        detail
    )

data class ResourceNotFoundException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.RESOURCE_NOT_FOUND.type,
    HttpStatus.NOT_FOUND,
    message,
    detail
)

data class InternalErrorException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.INTERNAL_ERROR.type,
    HttpStatus.INTERNAL_SERVER_ERROR,
    message,
    detail
)

data class TooManyResultsException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.TOO_MANY_RESULTS.type,
    HttpStatus.FORBIDDEN,
    message,
    detail
)

data class AccessDeniedException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.ACCESS_DENIED.type,
    HttpStatus.FORBIDDEN,
    message,
    detail
)

data class NotImplementedException(override val message: String, override val detail: String? = null) :
    APIException(
        ErrorType.NOT_IMPLEMENTED.type,
        HttpStatus.NOT_IMPLEMENTED,
        message,
        detail
    )

data class LdContextNotAvailableException(override val message: String, override val detail: String? = null) :
    APIException(
        ErrorType.LD_CONTEXT_NOT_AVAILABLE.type,
        HttpStatus.GATEWAY_TIMEOUT,
        message,
        detail
    )

data class NonexistentTenantException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.NONEXISTENT_TENANT.type,
    HttpStatus.NOT_FOUND,
    message,
    detail
)

data class TooComplexQueryException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.TOO_COMPLEX_QUERY.type,
    HttpStatus.FORBIDDEN,
    message,
    detail
)

data class NotAcceptableException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.NOT_ACCEPTABLE.type,
    HttpStatus.NOT_ACCEPTABLE,
    message,
    detail
)

data class JsonParseApiException(override val message: String, override val detail: String? = null) : APIException(
    ErrorType.INVALID_REQUEST.type,
    HttpStatus.BAD_REQUEST,
    message,
    detail
)

data class UnsupportedMediaTypeStatusApiException(override val message: String, override val detail: String? = null) :
    APIException(
        ErrorType.UNSUPPORTED_MEDIA_TYPE.type,
        HttpStatus.UNSUPPORTED_MEDIA_TYPE,
        message,
        detail
    )

data class JsonLdErrorApiResponse(override val message: String, override val detail: String) : APIException(
    ErrorType.BAD_REQUEST_DATA.type,
    HttpStatus.BAD_REQUEST,
    message,
    detail
)

data class UnprocessableEntityException(
    override val message: String,
    override val detail: String? = null
) : APIException(
    ErrorType.UNPROCESSABLE_ENTITY.type,
    HttpStatus.UNPROCESSABLE_ENTITY,
    message,
    detail
)

fun Throwable.toAPIException(specificMessage: String? = null): APIException =
    when (this) {
        is APIException -> this
        is LoaderException ->
            LdContextNotAvailableException(
                specificMessage ?: UNABLE_TO_LOAD_REMOTE_CONTEXT_MESSAGE,
                "Caused by: $this"
            )
        is JsonLdException ->
            if (this.code() == ErrorCode.LOADING_REMOTE_CONTEXT_FAILED ||
                this.code() == ErrorCode.LOADING_DOCUMENT_FAILED
            )
                LdContextNotAvailableException(
                    specificMessage ?: UNABLE_TO_LOAD_REMOTE_CONTEXT_MESSAGE,
                    "Caused by: $this"
                )
            else BadRequestDataException(UNEXPECTED_ERROR_PARSING_PAYLOAD_MESSAGE, "Caused by: $this")
        is JacksonException -> BadRequestDataException(specificMessage ?: this.localizedMessage)
        else -> InternalErrorException(specificMessage ?: this.localizedMessage)
    }

enum class ErrorType(val type: URI) {
    INVALID_REQUEST(URI("https://uri.etsi.org/ngsi-ld/errors/InvalidRequest")),
    BAD_REQUEST_DATA(URI("https://uri.etsi.org/ngsi-ld/errors/BadRequestData")),
    ALREADY_EXISTS(URI("https://uri.etsi.org/ngsi-ld/errors/AlreadyExists")),
    CONFLICT(URI("https://uri.etsi.org/ngsi-ld/errors/Conflict")),
    MULTI_STATUS(URI("https://uri.etsi.org/ngsi-ld/errors/MultiStatus")),
    BAD_GATEWAY(URI("https://uri.etsi.org/ngsi-ld/errors/BadGateway")), // defined only in TS 104 176 §6.3.5
    GATEWAY_TIMEOUT(URI("https://uri.etsi.org/ngsi-ld/errors/GatewayTimeout")), // defined only in TS 104 176 §6.3.5
    OPERATION_NOT_SUPPORTED(URI("https://uri.etsi.org/ngsi-ld/errors/OperationNotSupported")),
    RESOURCE_NOT_FOUND(URI("https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound")),
    INTERNAL_ERROR(URI("https://uri.etsi.org/ngsi-ld/errors/InternalError")),
    TOO_COMPLEX_QUERY(URI("https://uri.etsi.org/ngsi-ld/errors/TooComplexQuery")),
    TOO_MANY_RESULTS(URI("https://uri.etsi.org/ngsi-ld/errors/TooManyResults")),
    LD_CONTEXT_NOT_AVAILABLE(URI("https://uri.etsi.org/ngsi-ld/errors/LdContextNotAvailable")),
    ACCESS_DENIED(URI("https://uri.etsi.org/ngsi-ld/errors/AccessDenied")),
    NOT_IMPLEMENTED(URI("https://uri.etsi.org/ngsi-ld/errors/NotImplemented")),
    UNSUPPORTED_MEDIA_TYPE(URI("https://uri.etsi.org/ngsi-ld/errors/UnsupportedMediaType")),
    NOT_ACCEPTABLE(URI("https://uri.etsi.org/ngsi-ld/errors/NotAcceptable")),
    NONEXISTENT_TENANT(URI("https://uri.etsi.org/ngsi-ld/errors/NonexistentTenant")),
    UNPROCESSABLE_ENTITY(URI("https://uri.etsi.org/ngsi-ld/errors/UnprocessableEntity"))
}
