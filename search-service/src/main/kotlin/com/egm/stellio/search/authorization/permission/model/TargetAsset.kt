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
            types = types?.map { expandJsonLdTerm(it, contexts) },
        )

    fun compact(contexts: List<String>): TargetAsset =
        this.copy(
            types = types?.map { compactTerm(it, contexts) },
        )

    fun validate(): Either<APIException, Unit> =
        if (id == null && types == null && scopes == null) {
            BadRequestDataException(atLeastOneRequiredMessage("id", "types", "scopes")).left()
        } else if (id != null && (types != null || scopes != null)) {
            BadRequestDataException(cannotSpecifyWhenPresent("id", "types", "scopes")).left()
        } else if (id != null && !id.isAbsolute) {
            BadRequestDataException(invalidUriMessage(id.toString())).left()
        } else { Unit.right() }

    @JsonIgnore
    fun isTargetingEntity() = id != null
}
