package com.egm.stellio.search.common.model

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensure
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.EntitySelector
import com.egm.stellio.shared.model.JSONLD_CONTEXT_KW
import com.egm.stellio.shared.model.NGSILD_LOCATION_TERM
import com.egm.stellio.shared.model.NotImplementedException
import com.egm.stellio.shared.util.CommaSeparatedToSetConverter
import com.egm.stellio.shared.util.DataTypes
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.invalidTypeMessage
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.notImplementedMemberMessage
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.unparsableQueryMessage
import com.fasterxml.jackson.annotation.JsonFormat
import tools.jackson.databind.annotation.JsonDeserialize
import tools.jackson.databind.exc.UnrecognizedPropertyException

/**
 * A Query data type as defined in TS 104 175 §5.2.6.5.1.
 *
 * It represents the raw data as received in the API. To have a consistent validation handling, even mandatory
 * parameters are declared as optional here, validation is performed later in #{EntitiesQueryUtils}.
 */
data class Query private constructor(
    val type: String,
    val entities: List<EntitySelector>? = null,
    val attrs: List<String>? = null,
    val pick: List<String>? = null,
    val omit: List<String>? = null,
    val q: String? = null,
    val geoQ: UnparsedGeoQuery? = null,
    val temporalQ: UnparsedTemporalQuery? = null,
    val scopeQ: String? = null,
    val lang: String? = null,
    val datasetId: List<String>? = null,
    val join: String? = null,
    val joinLevel: Int? = null,
    val containedBy: List<String>? = null,
    val ordering: UnparsedOrderingParams? = null,
    @JsonDeserialize(converter = CommaSeparatedToSetConverter::class)
    val jsonKeys: Set<String>? = null,
    @JsonDeserialize(converter = CommaSeparatedToSetConverter::class)
    val expandValues: Set<String>? = null,
    @JsonDeserialize(converter = CommaSeparatedToSetConverter::class)
    val langProperties: Set<String>? = null
) {
    companion object {
        private val notImplementedMembers = listOf("csf", "createEntityMap", "entityMapLifetime")

        operator fun invoke(queryBody: Map<String, Any>): Either<APIException, Query> = either {
            runCatching {
                // the JSON-LD "@context" member, if present, is not part of the Query data type
                // (TS 104 175 §5.2.6.5.1)
                DataTypes.convertTo<Query>(queryBody.minus(JSONLD_CONTEXT_KW))
            }.fold(
                {
                    ensure(it.type == "Query") {
                        BadRequestDataException(invalidTypeMessage("Query"))
                    }
                    it
                },
                {
                    if (it is UnrecognizedPropertyException && it.propertyName in notImplementedMembers)
                        NotImplementedException(notImplementedMemberMessage(it.propertyName)).left().bind<Query>()
                    else
                        BadRequestDataException(unparsableQueryMessage(it.message)).left().bind<Query>()
                }
            )
        }
    }
}

data class UnparsedTemporalQuery(
    val timerel: String? = null,
    val timeAt: String? = null,
    val endTimeAt: String? = null,
    val aggrPeriodDuration: String? = null,
    @JsonDeserialize(converter = CommaSeparatedToSetConverter::class)
    val aggrMethods: Set<String>? = null,
    val lastN: Int? = null,
    val firstN: Int? = null,
    val timeproperty: String = "observedAt"
)

data class UnparsedGeoQuery(
    val geometry: String,
    val coordinates: List<Any>,
    val georel: String,
    val geoproperty: String = NGSILD_LOCATION_TERM
)

data class UnparsedOrderingParams(
    @JsonFormat(with = [JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY])
    val orderBy: List<String>?,
    val collation: String?,
    val geometry: String?,
    val coordinates: List<Any>?
)
