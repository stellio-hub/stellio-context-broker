package com.egm.stellio.search.authorization.permission.model

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.Scope
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.atLeastOneRequiredMessage
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.cannotSpecifyWhenPresent
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.invalidUriMessage
import com.egm.stellio.shared.util.ErrorMessages.Permission.ALL_TYPES_NOT_ALONE_MESSAGE
import com.egm.stellio.shared.util.JsonLdUtils.compactTerm
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdTerm
import com.fasterxml.jackson.annotation.JsonFormat
import com.fasterxml.jackson.annotation.JsonIgnore
import java.net.URI

data class TargetAsset(
    val id: URI? = null,
    @JsonFormat(with = [JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY])
    val types: List<ExpandedTerm>? = null,
    @JsonFormat(with = [JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY])
    val scopes: List<Scope>? = null
) {
    fun expand(contexts: List<String>): TargetAsset =
        this.copy(
            types = types?.map { if (it == ALL_TYPES) it else expandJsonLdTerm(it, contexts) },
        )

    fun compact(contexts: List<String>): TargetAsset =
        this.copy(
            types = types?.map { if (it == ALL_TYPES) it else compactTerm(it, contexts) },
        )

    fun validate(): Either<APIException, Unit> =
        if (id == null && types == null && scopes == null) {
            BadRequestDataException(atLeastOneRequiredMessage("id", "types", "scopes")).left()
        } else if (id != null && (types != null || scopes != null)) {
            BadRequestDataException(cannotSpecifyWhenPresent("id", "types", "scopes")).left()
        } else if (id != null && !id.isAbsolute) {
            BadRequestDataException(invalidUriMessage(id.toString())).left()
        } else if (types != null && types.size > 1 && types.contains(ALL_TYPES)) {
            BadRequestDataException(ALL_TYPES_NOT_ALONE_MESSAGE).left()
        } else { Unit.right() }

    @JsonIgnore
    fun isTargetingEntity() = id != null

    // in storage, a null types column already means "every type", so the "*" marker is not persisted
    @JsonIgnore
    fun storedTypes(): List<ExpandedTerm>? = types?.takeUnless { it == listOf(ALL_TYPES) }

    companion object {
        const val ALL_TYPES = "*"

        fun fromStorage(id: URI?, types: List<ExpandedTerm>?, scopes: List<Scope>?): TargetAsset =
            TargetAsset(
                id = id,
                types = types ?: listOf(ALL_TYPES).takeIf { id == null && scopes == null },
                scopes = scopes
            )
    }
}
