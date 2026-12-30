package com.egm.stellio.search.entity.web

import arrow.core.Either
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.NGSILD_ALL_ENTITIES
import com.egm.stellio.shared.model.NGSILD_LOCAL
import com.egm.stellio.shared.model.NgsiLdEntity
import com.egm.stellio.shared.model.toErrorResponse
import com.egm.stellio.shared.util.toUri
import com.fasterxml.jackson.annotation.JsonIgnore
import org.springframework.http.HttpStatus
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import java.net.URI

/**
 * BatchOperationResult (OperationResult) type as defined in TS 104 175 §5.2.6.8.1
 */
data class BatchOperationResult(
    val success: MutableList<URI> = mutableListOf(),
    val errors: MutableList<BatchEntityError> = mutableListOf()
) {

    operator fun plusAssign(other: BatchOperationResult) {
        success.addAll(other.success)
        errors.addAll(other.errors)
    }

    @JsonIgnore
    fun addEntitiesToErrors(entities: List<Pair<String, APIException>>) =
        entities.forEach {
            errors.add(BatchEntityError(it.first.toUri(), it.second.toProblemDetail()))
        }

    fun addEither(either: Either<APIException, *>, entityId: URI, csrId: URI? = null) {
        either.fold(
            { this.errors.add(BatchEntityError(entityId, it.toProblemDetail(), csrId)) },
            { this.success.add(csrId ?: NGSILD_LOCAL) }
        )
    }

    // for operations on a set of entities (e.g. Purge Entities): one error per requested id,
    // or a single one with urn:ngsi-ld:* when the entities are not selected by their ids
    fun addEitherForEntityIds(either: Either<APIException, *>, entityIds: Set<URI>, csrId: URI? = null) {
        either.fold(
            { error ->
                entityIds.ifEmpty { setOf(NGSILD_ALL_ENTITIES) }.forEach {
                    this.errors.add(BatchEntityError(it, error.toProblemDetail(), csrId))
                }
            },
            { this.success.add(csrId ?: NGSILD_LOCAL) }
        )
    }

    // the BatchOperationResult is also used for distributed provision operations
    // for those endpoints, a single error is returned if the all operation failed at once
    fun toNonBatchEndpointResponse(
        entityId: URI,
        successStatus: HttpStatus,
        addLocation: Boolean = false
    ): ResponseEntity<*> {
        val location = URI("/ngsi-ld/v1/entities/$entityId")
        return when {
            this.errors.isEmpty() ->
                ResponseEntity.status(successStatus)
                    .let {
                        if (addLocation) it.location(location) else it
                    }.build<String>()

            this.success.isEmpty() && this.errors.size == 1 ->
                this.errors.first().error.toErrorResponse()

            else ->
                ResponseEntity.status(HttpStatus.MULTI_STATUS)
                    .let {
                        if (addLocation) it.location(location) else it
                    }
                    .body(this)
        }
    }
}

/**
 * BatchEntityError type as defined in TS 104 175 §5.2.6.8.2
 */
data class BatchEntityError(
    val entityId: URI,
    val error: ProblemDetail,
    val registrationId: URI? = null
)

typealias JsonLdNgsiLdEntity = Pair<ExpandedEntity, NgsiLdEntity>

fun JsonLdNgsiLdEntity.entityId(): URI = this.second.id

// a temporary data class to hold the result of deserializing, expanding and transforming to NGSI-LD entities
// the entities received in a batch operation
data class BatchEntityPreparation(
    val success: List<JsonLdNgsiLdEntity> = emptyList(),
    val errors: List<Pair<String, APIException>> = emptyList()
)
