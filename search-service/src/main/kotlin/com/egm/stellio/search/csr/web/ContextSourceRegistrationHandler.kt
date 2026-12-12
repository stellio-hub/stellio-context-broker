package com.egm.stellio.search.csr.web

import arrow.core.raise.either
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.csr.model.CSRFilters
import com.egm.stellio.search.csr.model.ContextSourceRegistration.Companion.deserialize
import com.egm.stellio.search.csr.model.serialize
import com.egm.stellio.search.csr.service.ContextSourceRegistrationService
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.queryparameter.AllowedParameters
import com.egm.stellio.shared.queryparameter.OptionsValue
import com.egm.stellio.shared.queryparameter.PaginationQuery.Companion.parsePaginationParameters
import com.egm.stellio.shared.queryparameter.QP
import com.egm.stellio.shared.queryparameter.QueryParameter
import com.egm.stellio.shared.util.JSON_LD_CONTENT_TYPE
import com.egm.stellio.shared.util.JSON_MERGE_PATCH_CONTENT_TYPE
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.buildQueryResponse
import com.egm.stellio.shared.util.checkAndGetContext
import com.egm.stellio.shared.util.getApplicableMediaType
import com.egm.stellio.shared.util.getContextFromLinkHeaderOrDefault
import com.egm.stellio.shared.util.prepareGetSuccessResponseHeaders
import com.egm.stellio.shared.web.BaseHandler
import kotlinx.coroutines.reactive.awaitFirst
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.util.MultiValueMap
import org.springframework.validation.annotation.Validated
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import reactor.core.publisher.Mono
import java.net.URI

@RestController
@RequestMapping("/ngsi-ld/v1/csourceRegistrations")
@Validated
class ContextSourceRegistrationHandler(
    private val applicationProperties: ApplicationProperties,
    private val contextSourceRegistrationService: ContextSourceRegistrationService,
    private val authorizationService: AuthorizationService
) : BaseHandler() {

    /**
     * Implements TS 104 176 §9.2.3.2 - Create ContextSourceRegistration
     */
    @PostMapping(consumes = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun create(
        @RequestHeader httpHeaders: HttpHeaders,
        @RequestBody requestBody: Mono<String>
    ): ResponseEntity<*> = either {
        authorizationService.userIsAdmin().bind()
        val body = requestBody.awaitFirst().deserializeAsMap()
        val contexts = checkAndGetContext(httpHeaders, body, applicationProperties.contexts.core).bind()

        val contextSourceRegistration = deserialize(body, contexts).bind()

        contextSourceRegistrationService.create(contextSourceRegistration).bind()

        ResponseEntity.status(HttpStatus.CREATED)
            .location(URI("/ngsi-ld/v1/csourceRegistrations/${contextSourceRegistration.id}"))
            .build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §9.2.3.1 - Query ContextSourceRegistrations
     */
    @GetMapping(produces = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun query(
        @RequestHeader httpHeaders: HttpHeaders,
        @AllowedParameters(
            implemented = [
                QP.OPTIONS, QP.COUNT, QP.OFFSET, QP.LIMIT,
                QP.ID, QP.TYPE, QP.ID_PATTERN, QP.ATTRS
            ],
            notImplemented = [
                QP.Q, QP.CSF,
                QP.GEOMETRY, QP.GEOREL, QP.COORDINATES, QP.GEOPROPERTY,
                QP.TIMEPROPERTY, QP.TIMEREL, QP.TIMEAT, QP.ENDTIMEAT,
                QP.GEOMETRY_PROPERTY, QP.LANG, QP.SCOPEQ,
            ]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        authorizationService.userIsAdmin().bind()
        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val mediaType = getApplicableMediaType(httpHeaders).bind()
        val csrFilters = CSRFilters.fromQueryParameters(queryParams, contexts).bind()

        val includeSysAttrs = queryParams.getOrDefault(QueryParameter.OPTIONS.key, emptyList())
            .contains(OptionsValue.SYS_ATTRS.value)
        val paginationQuery = parsePaginationParameters(
            queryParams,
            applicationProperties.pagination.limitDefault,
            applicationProperties.pagination.limitMax
        ).bind()
        val contextSourceRegistrations = contextSourceRegistrationService.getContextSourceRegistrations(
            csrFilters,
            paginationQuery.limit,
            paginationQuery.offset,
            includeExpired = true
        ).serialize(contexts, mediaType, includeSysAttrs)
        val contextSourceRegistrationsCount = contextSourceRegistrationService.getContextSourceRegistrationsCount(
            csrFilters,
            includeExpired = true
        ).bind()

        buildQueryResponse(
            contextSourceRegistrations,
            contextSourceRegistrationsCount,
            "/ngsi-ld/v1/csourceRegistrations",
            paginationQuery,
            queryParams,
            mediaType,
            contexts
        )
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §9.3.3.1 - Retrieve ContextSourceRegistration
     */
    @GetMapping("/{contextSourceRegistrationId}", produces = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun retrieve(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable contextSourceRegistrationId: URI,
        @AllowedParameters(implemented = [QP.OPTIONS])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        authorizationService.userIsAdmin().bind()
        val options = queryParams.getFirst(QP.OPTIONS.key)
        val includeSysAttrs = options?.contains(OptionsValue.SYS_ATTRS.value) ?: false
        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val mediaType = getApplicableMediaType(httpHeaders).bind()

        val contextSourceRegistration = contextSourceRegistrationService.getById(contextSourceRegistrationId).bind()

        prepareGetSuccessResponseHeaders(mediaType, contexts)
            .body(contextSourceRegistration.serialize(contexts, mediaType, includeSysAttrs))
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    @PatchMapping(
        "/{id}",
        consumes = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE, JSON_MERGE_PATCH_CONTENT_TYPE]
    )
    suspend fun update(
        @PathVariable id: URI,
        @RequestHeader httpHeaders: HttpHeaders,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters // no query parameter is allowed
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        authorizationService.userIsAdmin().bind()
        val currentCSR = contextSourceRegistrationService.getById(id).bind()

        val body = requestBody.awaitFirst().deserializeAsMap()
        val contexts = checkAndGetContext(httpHeaders, body, applicationProperties.contexts.core).bind()

        val csr = currentCSR.mergeWithFragment(body, contexts).bind()

        contextSourceRegistrationService.upsert(csr).bind()

        ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §9.3.3.3 - Delete ContextSourceRegistration
     */
    @DeleteMapping("/{contextSourceRegistrationId}")
    suspend fun delete(
        @PathVariable contextSourceRegistrationId: URI,
        @AllowedParameters // no query parameter is defined in the specification
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        authorizationService.userIsAdmin().bind()

        contextSourceRegistrationService.delete(contextSourceRegistrationId).bind()

        ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )
}
