package com.egm.stellio.search.authorization.permission.web

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import com.egm.stellio.search.authorization.permission.model.Action
import com.egm.stellio.search.authorization.permission.model.Permission
import com.egm.stellio.search.authorization.permission.model.Permission.Companion.deserialize
import com.egm.stellio.search.authorization.permission.model.PermissionFilters
import com.egm.stellio.search.authorization.permission.model.PermissionFilters.Companion.PermissionKind
import com.egm.stellio.search.authorization.permission.service.PermissionService
import com.egm.stellio.search.authorization.subject.service.SubjectReferentialService
import com.egm.stellio.search.entity.service.EntityQueryService
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.AccessDeniedException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.JSONLD_CONTEXT_KW
import com.egm.stellio.shared.queryparameter.AllowedParameters
import com.egm.stellio.shared.queryparameter.OptionsValue
import com.egm.stellio.shared.queryparameter.PaginationQuery.Companion.parsePaginationParameters
import com.egm.stellio.shared.queryparameter.QP
import com.egm.stellio.shared.queryparameter.QueryParameter
import com.egm.stellio.shared.util.AuthContextModel.AUTHENTICATED_SUBJECT
import com.egm.stellio.shared.util.AuthContextModel.AUTH_ASSIGNEE_TERM
import com.egm.stellio.shared.util.AuthContextModel.AUTH_ASSIGNER_TERM
import com.egm.stellio.shared.util.AuthContextModel.AUTH_TARGET_TERM
import com.egm.stellio.shared.util.AuthContextModel.AUTH_TERM_SUBJECT_ID
import com.egm.stellio.shared.util.AuthContextModel.GENERIC_SUBJECTS
import com.egm.stellio.shared.util.AuthContextModel.PUBLIC_SUBJECT
import com.egm.stellio.shared.util.DataTypes
import com.egm.stellio.shared.util.ErrorMessages.Permission.AUTHENTICATED_MANAGED_PROHIBITED_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Permission.OWN_PERMISSION_CREATE_UPDATE_PROHIBITED_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Permission.OWN_PERMISSION_DELETE_PROHIBITED_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Permission.PUBLIC_NON_READ_PROHIBITED_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Permission.unauthorizedRetrieveMessage
import com.egm.stellio.shared.util.JSON_LD_CONTENT_TYPE
import com.egm.stellio.shared.util.JSON_LD_MEDIA_TYPE
import com.egm.stellio.shared.util.JSON_MERGE_PATCH_CONTENT_TYPE
import com.egm.stellio.shared.util.JsonLdUtils.compactEntity
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.buildQueryResponse
import com.egm.stellio.shared.util.getApplicableMediaType
import com.egm.stellio.shared.util.getAuthzContextFromLinkHeaderOrDefault
import com.egm.stellio.shared.util.getAuthzContextFromRequestOrDefault
import com.egm.stellio.shared.util.getSubFromSecurityContext
import com.egm.stellio.shared.util.parseAndExpandQueryParameter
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
@RequestMapping("/ngsi-ld/v1/auth/permissions")
@Validated
class PermissionHandler(
    private val applicationProperties: ApplicationProperties,
    private val permissionService: PermissionService,
    private val subjectReferentialService: SubjectReferentialService,
    private val entityQueryService: EntityQueryService
) : BaseHandler() {

    @PostMapping(consumes = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun create(
        @RequestHeader httpHeaders: HttpHeaders,
        @RequestBody requestBody: Mono<String>
    ): ResponseEntity<*> = either {
        val body = requestBody.awaitFirst().deserializeAsMap()
        val contexts = getAuthzContextFromRequestOrDefault(httpHeaders, body, applicationProperties.contexts).bind()
        val sub = getSubFromSecurityContext()

        val permission = deserialize(body, contexts).bind().copy(assigner = sub)
        checkCanCreateOrUpdate(permission).bind()

        permissionService.create(permission).bind()

        ResponseEntity.status(HttpStatus.CREATED)
            .location(URI("/ngsi-ld/v1/auth/permissions/${permission.id}"))
            .build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    @GetMapping(produces = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun queryOnlyAdmin(
        @RequestHeader httpHeaders: HttpHeaders,
        @AllowedParameters(
            implemented = [
                QP.OPTIONS, QP.COUNT, QP.OFFSET, QP.LIMIT,
                QP.ACTION, QP.ASSIGNEE, QP.ASSIGNER,
                QP.TARGET_ID, QP.DETAILS, QP.DETAILS_PICK,
                QP.TARGET_TYPE, QP.TARGET_SCOPEQ
            ],
            notImplemented = []
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = query(httpHeaders, queryParams, PermissionKind.ADMIN)

    @GetMapping(path = [ "/assigned"], produces = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun queryOnlyAssigned(
        @RequestHeader httpHeaders: HttpHeaders,
        @AllowedParameters(
            implemented = [
                QP.OPTIONS, QP.COUNT, QP.OFFSET, QP.LIMIT,
                QP.ACTION, QP.ASSIGNEE, QP.ASSIGNER,
                QP.TARGET_ID, QP.DETAILS, QP.DETAILS_PICK,
                QP.TARGET_TYPE, QP.TARGET_SCOPEQ
            ],
            notImplemented = []
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = query(httpHeaders, queryParams, PermissionKind.ASSIGNED)

    suspend fun query(
        httpHeaders: HttpHeaders,
        queryParams: MultiValueMap<String, String>,
        kind: PermissionKind
    ) = either {
        val contexts = getAuthzContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts).bind()
        val mediaType = getApplicableMediaType(httpHeaders).bind()
        val permissionFilters = PermissionFilters.fromQueryParameters(
            queryParams,
            contexts,
            kind
        ).bind()
        val includeSysAttrs = queryParams.getOrDefault(QP.OPTIONS.key, emptyList())
            .contains(OptionsValue.SYS_ATTRS.value)
        val includeDetails = queryParams.getFirst(QP.DETAILS.key)?.toBoolean() ?: false
        val pickDetailsAttributes = parseAndExpandQueryParameter(
            queryParams.getFirst(QueryParameter.DETAILS_PICK.key),
            contexts
        )
        val paginationQuery = parsePaginationParameters(
            queryParams,
            applicationProperties.pagination.limitDefault,
            applicationProperties.pagination.limitMax
        ).bind()
        val permissions = serializePermissions(
            permissionService.getPermissions(
                permissionFilters,
                paginationQuery.limit,
                paginationQuery.offset,
            ).bind(),
            contexts,
            mediaType,
            includeSysAttrs,
            includeDetails,
            pickDetailsAttributes
        ).bind()
        val permissionsCount = permissionService.getPermissionsCount(
            permissionFilters
        ).bind()

        buildQueryResponse(
            permissions,
            permissionsCount,
            "/ngsi-ld/v1/auth/permissions",
            paginationQuery,
            queryParams,
            mediaType,
            contexts
        )
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    @GetMapping("/{permissionId}", produces = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun retrieve(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable permissionId: URI,
        @AllowedParameters(implemented = [QP.OPTIONS, QP.DETAILS, QP.DETAILS_PICK])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val options = queryParams.getFirst(QP.OPTIONS.key)
        val includeSysAttrs = options?.contains(OptionsValue.SYS_ATTRS.value) ?: false
        val includeDetails = queryParams.getFirst(QP.DETAILS.key)?.toBoolean() ?: false
        val contexts = getAuthzContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts).bind()
        val pickDetailsAttributes = parseAndExpandQueryParameter(
            queryParams.getFirst(QueryParameter.DETAILS_PICK.key),
            contexts
        )
        val mediaType = getApplicableMediaType(httpHeaders).bind()

        val claims = subjectReferentialService.getCurrentSubjectClaims().bind()

        val permission = permissionService.getById(permissionId).bind()

        if (permission.assignee !in claims &&
            permissionService.hasPermissionOnTarget(permission.target, Action.MANAGE_PERMISSION).isLeft()
        ) {
            AccessDeniedException(unauthorizedRetrieveMessage(permissionId)).left().bind<String>()
        }

        prepareGetSuccessResponseHeaders(mediaType, contexts)
            .body(
                serializePermission(
                    permission,
                    contexts,
                    mediaType,
                    includeSysAttrs,
                    includeDetails,
                    pickDetailsAttributes
                ).bind()
            )
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    @PatchMapping(
        "/{permissionId}",
        consumes = [MediaType.APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE, JSON_MERGE_PATCH_CONTENT_TYPE]
    )
    suspend fun update(
        @PathVariable permissionId: URI,
        @RequestHeader httpHeaders: HttpHeaders,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters // no query parameter is allowed
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val currentPermission = permissionService.getById(permissionId).bind()
        permissionService.hasPermissionOnTarget(currentPermission.target, Action.MANAGE_PERMISSION).bind()

        if (Action.OWN in currentPermission.action) {
            BadRequestDataException(OWN_PERMISSION_CREATE_UPDATE_PROHIBITED_MESSAGE).left().bind<APIException>()
        }

        val body = requestBody.awaitFirst().deserializeAsMap()
        val contexts = getAuthzContextFromRequestOrDefault(httpHeaders, body, applicationProperties.contexts).bind()

        val permission = currentPermission.mergeWithFragment(body, contexts).bind()
        checkCanCreateOrUpdate(permission).bind()

        permissionService.upsert(permission).bind()

        ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    @DeleteMapping("/{permissionId}")
    suspend fun delete(
        @PathVariable permissionId: URI,
        @AllowedParameters // no query parameter is allowed
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val currentPermission = permissionService.getById(permissionId).bind()
        checkCanDelete(currentPermission).bind()

        if (Action.OWN in currentPermission.action) {
            BadRequestDataException(OWN_PERMISSION_DELETE_PROHIBITED_MESSAGE).left().bind<APIException>()
        }

        permissionService.delete(permissionId).bind()

        ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    private suspend fun checkCanCreateOrUpdate(permission: Permission): Either<APIException, Unit> = either {
        permission.validate().bind()
        permissionService.hasPermissionOnTarget(permission.target, Action.MANAGE_PERMISSION).bind()

        if (Action.OWN in permission.action) {
            raise(BadRequestDataException(OWN_PERMISSION_CREATE_UPDATE_PROHIBITED_MESSAGE))
        }

        if (permission.assignee == AUTHENTICATED_SUBJECT &&
            permission.action.any { it == Action.MANAGE_PERMISSION || it == Action.ADMIN }
        ) {
            raise(BadRequestDataException(AUTHENTICATED_MANAGED_PROHIBITED_MESSAGE))
        }

        if (permission.assignee == PUBLIC_SUBJECT && permission.action != setOf(Action.READ)) {
            BadRequestDataException(PUBLIC_NON_READ_PROHIBITED_MESSAGE).left().bind<APIException>()
        }

        if (!permission.grants(Action.CREATE)) {
            permission.target.id?.let { entityQueryService.checkEntityExistence(it, excludeDeleted = false).bind() }
        }
    }

    private suspend fun checkCanDelete(permission: Permission): Either<APIException, Unit> =
        permissionService.hasPermissionOnTarget(
            permission.target,
            Action.MANAGE_PERMISSION
        )

    private suspend fun serializePermission(
        expandedPermission: Permission,
        contexts: List<String>,
        mediaType: MediaType = JSON_LD_MEDIA_TYPE,
        includeSysAttrs: Boolean = false,
        includeDetails: Boolean = false,
        pickAttributes: Set<String> = emptySet()
    ): Either<APIException, String> = either {
        val permission = expandedPermission.compact(contexts)
        val permissionMap = DataTypes.convertTo<Map<String, Any>>(permission.compact(contexts)).plus(
            JSONLD_CONTEXT_KW to contexts
        ).let { DataTypes.toFinalRepresentation(it, mediaType, includeSysAttrs) }.toMutableMap()

        if (includeDetails) {
            if (permission.assignee !in GENERIC_SUBJECTS) {
                permissionMap[AUTH_ASSIGNEE_TERM] = subjectReferentialService.retrieve(permission.assignee)
                    .fold(
                        { mapOf(AUTH_TERM_SUBJECT_ID to permission.assignee) },
                        { it.toSerializableMap() }
                    )
            }
            permission.assigner?.let { assigner ->
                permissionMap[AUTH_ASSIGNER_TERM] = subjectReferentialService.retrieve(assigner)
                    .fold(
                        { mapOf(AUTH_TERM_SUBJECT_ID to assigner) },
                        { it.toSerializableMap() }
                    )
            }
            permission.target.id?.let { id ->
                entityQueryService.queryEntity(id, excludeDeleted = false).getOrNull()?.let {
                    permissionMap[AUTH_TARGET_TERM] =
                        compactEntity(it.filterAttributes(pickAttributes), contexts).minus(JSONLD_CONTEXT_KW)
                }
            }
        }

        DataTypes.serialize(permissionMap)
    }

    private suspend fun serializePermissions(
        permissions: List<Permission>,
        contexts: List<String>,
        mediaType: MediaType = JSON_LD_MEDIA_TYPE,
        includeSysAttrs: Boolean,
        includeDetails: Boolean,
        pickDetailsAttributes: Set<String> = emptySet()
    ): Either<APIException, String> = either {
        permissions.map {
            serializePermission(it, contexts, mediaType, includeSysAttrs, includeDetails, pickDetailsAttributes).bind()
        }.toString()
    }
}
