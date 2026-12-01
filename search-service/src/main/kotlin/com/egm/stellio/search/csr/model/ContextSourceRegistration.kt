package com.egm.stellio.search.csr.model

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.right
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.JSONLD_CONTEXT_KW
import com.egm.stellio.shared.model.KeyValuePair
import com.egm.stellio.shared.model.NGSILD_CSR_TERM
import com.egm.stellio.shared.model.NGSILD_EXPIRES_AT_TERM
import com.egm.stellio.shared.model.NGSILD_ID_TERM
import com.egm.stellio.shared.model.NGSILD_NULL
import com.egm.stellio.shared.model.toAPIException
import com.egm.stellio.shared.util.DataTypes.convertTo
import com.egm.stellio.shared.util.DataTypes.serialize
import com.egm.stellio.shared.util.DataTypes.toFinalRepresentation
import com.egm.stellio.shared.util.ErrorMessages.Csr.CSR_INFORMATION_EMPTY_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Csr.csrFailedToParseMessage
import com.egm.stellio.shared.util.ErrorMessages.Csr.csrIdCannotBeModifiedMessage
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.invalidTypeMessage
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.invalidUriMessage
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.memberMustBeFutureMessage
import com.egm.stellio.shared.util.JSON_LD_MEDIA_TYPE
import com.egm.stellio.shared.util.JsonUtils.deserializeAs
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.ngsiLdDateTime
import com.egm.stellio.shared.util.toUri
import com.fasterxml.jackson.annotation.JsonIgnore
import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.annotation.JsonProperty
import org.springframework.http.MediaType
import java.net.URI
import java.time.ZonedDateTime
import java.util.UUID

typealias SingleEntityInfoCSR = ContextSourceRegistration

/**
 * CSourceRegistration type as defined in TS 104 175 §5.2.6.5.3
 */
data class ContextSourceRegistration(
    val id: URI = "urn:ngsi-ld:ContextSourceRegistration:${UUID.randomUUID()}".toUri(),
    val endpoint: URI,
    val registrationName: String? = null,
    val type: String = NGSILD_CSR_TERM,
    val mode: Mode = Mode.INCLUSIVE,
    val information: List<RegistrationInfo> = emptyList(),
    val operations: List<Operation> = listOf(Operation.FEDERATION_OPS),
    val createdAt: ZonedDateTime = ngsiLdDateTime(),
    val modifiedAt: ZonedDateTime = createdAt,
    val observationInterval: TimeInterval? = null,
    val managementInterval: TimeInterval? = null,
    val expiresAt: ZonedDateTime? = null,
    val contextSourceInfo: List<KeyValuePair>? = null,
    val tenant: String? = null,
    val status: StatusType? = null,
    @JsonInclude(value = JsonInclude.Include.NON_DEFAULT)
    val timesSent: Int = 0,
    @JsonInclude(value = JsonInclude.Include.NON_DEFAULT)
    val timesFailed: Int = 0,
    val lastFailure: ZonedDateTime? = null,
    val lastSuccess: ZonedDateTime? = null,
) {
    @JsonIgnore
    fun isAuxiliary(): Boolean = mode == Mode.AUXILIARY

    @JsonIgnore
    fun isMatchingOperation(operation: Operation): Boolean =
        operations.any { it in operation.getMatchingOperations() }

    @JsonIgnore
    fun isTypeAllowed(type: ExpandedTerm): Boolean =
        information.any { it.allowsType(type) }

    // a type and an attribute are only allowed together if they are declared in the same RegistrationInfo
    @JsonIgnore
    fun isAttributeAllowed(attribute: ExpandedTerm, forType: ExpandedTerm? = null): Boolean =
        information.any { it.allowsAttribute(attribute) && (forType == null || it.allowsType(forType)) }

    data class TimeInterval(
        val start: ZonedDateTime,
        val end: ZonedDateTime? = null
    )

    fun expand(contexts: List<String>): ContextSourceRegistration =
        this.copy(information = information.map { it.expand(contexts) })

    fun compact(contexts: List<String>): ContextSourceRegistration =
        this.copy(information = information.map { it.compact(contexts) })

    fun serialize(
        contexts: List<String>,
        mediaType: MediaType = JSON_LD_MEDIA_TYPE,
        includeSysAttrs: Boolean = false
    ): String {
        return serialize(
            convertTo<Map<String, Any>>(
                this.compact(contexts)
            ).plus(
                JSONLD_CONTEXT_KW to contexts
            ).let { toFinalRepresentation(it, mediaType, includeSysAttrs) }
        )
    }

    fun validate() = either {
        checkTypeIsContextSourceRegistration().bind()
        checkIdIsValid().bind()
        checkExpiresAtInTheFuture().bind()
        checkInformationIsNotEmpty().bind()
        information.map { it.validate().bind() }
    }

    private fun checkTypeIsContextSourceRegistration(): Either<APIException, Unit> =
        if (type != NGSILD_CSR_TERM)
            BadRequestDataException(invalidTypeMessage(NGSILD_CSR_TERM)).left()
        else Unit.right()

    private fun checkIdIsValid(): Either<APIException, Unit> =
        if (!id.isAbsolute)
            BadRequestDataException(invalidUriMessage("$id")).left()
        else Unit.right()

    private fun checkExpiresAtInTheFuture(): Either<APIException, Unit> =
        if (expiresAt != null && expiresAt.isBefore(ngsiLdDateTime()))
            BadRequestDataException(memberMustBeFutureMessage(NGSILD_EXPIRES_AT_TERM)).left()
        else Unit.right()

    private fun checkInformationIsNotEmpty(): Either<APIException, Unit> =
        if (information.isEmpty())
            BadRequestDataException(CSR_INFORMATION_EMPTY_MESSAGE).left()
        else Unit.right()

    @JsonIgnore
    fun getAttributesMatchingCSFAndEntity(
        csrFilters: CSRFilters,
        entity: ExpandedEntity,
    ): Set<ExpandedTerm> {
        val matchingRegistrationsInfo = getMatchingInformation(csrFilters)

        val attributes =
            if (matchingRegistrationsInfo.any { it.getAttributeNames() == null }) null
            else matchingRegistrationsInfo.flatMap { it.getAttributeNames()!! }.toSet()

        return entity.getAttributes().filter { (expandedTerm, _) ->
            attributes == null || expandedTerm in attributes
        }.keys
    }

    fun toSingleEntityInfoCSRList(csrFilters: CSRFilters): List<SingleEntityInfoCSR> =
        this.information.flatMap { registrationInfo ->
            registrationInfo.entities?.map {
                this.copy(information = listOf(registrationInfo.copy(entities = listOf(it))))
            } ?: listOf(this.copy(information = listOf(registrationInfo)))
        }.filter { it.matchCSF(csrFilters) }

    fun mergeWithFragment(
        fragment: Map<String, Any>,
        contexts: List<String>
    ): Either<APIException, ContextSourceRegistration> = either {
        // a removed or different id would make the upsert insert or overwrite another registration
        if (fragment.containsKey(NGSILD_ID_TERM) && fragment[NGSILD_ID_TERM] != id.toString())
            raise(BadRequestDataException(csrIdCannotBeModifiedMessage(id)))
        val (removedMembers, updatedMembers) = fragment.entries.partition { it.value == NGSILD_NULL }
        val mergedCSR = convertTo<Map<String, Any>>(this@ContextSourceRegistration)
            .minus(removedMembers.map { it.key }.toSet())
            .plus(updatedMembers.map { it.toPair() })
        deserialize(mergedCSR, contexts).bind()
            .copy(modifiedAt = ngsiLdDateTime())
    }

    private fun getMatchingInformation(csrFilters: CSRFilters): List<RegistrationInfo> =
        information.filter { it.matchCSF(csrFilters) }

    private fun matchCSF(csrFilters: CSRFilters): Boolean = information.any { it.matchCSF(csrFilters) }

    companion object {

        fun deserialize(
            input: Map<String, Any>,
            contexts: List<String>
        ): Either<APIException, ContextSourceRegistration> =
            runCatching {
                deserializeAs<ContextSourceRegistration>(serializeObject(input.plus(JSONLD_CONTEXT_KW to contexts)))
                    .expand(contexts)
            }.fold(
                { it.right() },
                { it.toAPIException(csrFailedToParseMessage(it.message)).left() }
            )
    }

    enum class StatusType(val status: String) {
        @JsonProperty("ok")
        OK("ok"),

        @JsonProperty("failed")
        FAILED("failed")
    }
}

fun List<ContextSourceRegistration>.serialize(
    contexts: List<String>,
    mediaType: MediaType = JSON_LD_MEDIA_TYPE,
    includeSysAttrs: Boolean = false
): String = this.map {
    it.serialize(contexts, mediaType, includeSysAttrs)
}.toString()
