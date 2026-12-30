package com.egm.stellio.shared.util

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.right
import com.apicatalog.jsonld.JsonLdException
import com.apicatalog.jsonld.loader.LoaderException
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.COMPACTED_ATTRIBUTES_TERMS
import com.egm.stellio.shared.model.COMPACTED_ENTITY_CORE_MEMBERS
import com.egm.stellio.shared.model.CompactedAttributeInstance
import com.egm.stellio.shared.model.CompactedEntity
import com.egm.stellio.shared.model.ExpandedAttribute
import com.egm.stellio.shared.model.ExpandedAttributeInstances
import com.egm.stellio.shared.model.ExpandedAttributes
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ExpandedNonReifiedPropertyValue
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.JSONLD_CONTEXT_KW
import com.egm.stellio.shared.model.JSONLD_ID_KW
import com.egm.stellio.shared.model.JSONLD_LIST_KW
import com.egm.stellio.shared.model.JSONLD_TYPE_KW
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.model.NGSILD_DATE_TIME_TYPE
import com.egm.stellio.shared.model.NGSILD_GEOPROPERTY_TERM
import com.egm.stellio.shared.model.NGSILD_ID_TERM
import com.egm.stellio.shared.model.NGSILD_NULL
import com.egm.stellio.shared.model.NGSILD_PROPERTY_TYPE
import com.egm.stellio.shared.model.NGSILD_PROPERTY_VALUE
import com.egm.stellio.shared.model.NGSILD_RELATIONSHIP_OBJECT
import com.egm.stellio.shared.model.NGSILD_RELATIONSHIP_TYPE
import com.egm.stellio.shared.model.NGSILD_SCOPE_IRI
import com.egm.stellio.shared.model.NGSILD_SCOPE_TERM
import com.egm.stellio.shared.model.NGSILD_TYPE_TERM
import com.egm.stellio.shared.model.NGSILD_UNIT_CODE_TERM
import com.egm.stellio.shared.model.NGSILD_VALUE_TERM
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.model.toAPIException
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.geoPropertyValueNotGeoJsonMessage
import com.egm.stellio.shared.util.ErrorMessages.JsonLd.UNABLE_TO_EXPAND_PAYLOAD_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.JsonLdContextServer.contextInvalidMessage
import com.egm.stellio.shared.util.ErrorMessages.JsonLdContextServer.contextNotFoundInCacheMessage
import com.egm.stellio.shared.util.JsonUtils.deserializeAs
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.JsonUtils.deserializeObject
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.net.URI
import java.time.ZonedDateTime

object JsonLdUtils {

    val logger: Logger = LoggerFactory.getLogger(javaClass)

    private val coroutineScope = CoroutineScope(Dispatchers.Default + SupervisorJob())

    fun deleteAndReload(context: URI, reload: Boolean): Either<APIException, Unit> =
        if (JsonLdProcessor.evict(context)) {
            if (reload) {
                // force a reload by expanding a random term from the core context
                expandJsonLdTerm(NGSILD_UNIT_CODE_TERM, context.toString())
            }
            Unit.right()
        } else ResourceNotFoundException(contextNotFoundInCacheMessage(context.toString())).left()

    suspend fun expandDeserializedPayload(
        deserializedPayload: Map<String, Any>,
        contexts: List<String>
    ): Map<String, Any> =
        doJsonLdExpansion(deserializedPayload, contexts)

    suspend fun expandJsonLdEntitySafe(
        input: Map<String, Any>,
        contexts: List<String>
    ): Either<APIException, ExpandedEntity> =
        runCatching {
            doJsonLdExpansion(input, contexts)
        }.fold({
            ExpandedEntity(it).right()
        }, {
            if (it is APIException) it.left()
            else it.toAPIException().left()
        })

    suspend fun expandJsonLdEntity(input: Map<String, Any>, contexts: List<String>): ExpandedEntity =
        ExpandedEntity(doJsonLdExpansion(input, contexts))

    suspend fun expandJsonLdEntity(input: String, contexts: List<String>): ExpandedEntity =
        expandJsonLdEntity(input.deserializeAsMap(), contexts)

    fun expandJsonLdTerm(term: String, context: String): String =
        expandJsonLdTerm(term, listOf(context))

    /**
     * Expand a term using the provided context, memoizing the result in the caller-provided cache so a term
     * repeated across a batch is only expanded once.
     */
    fun expandJsonLdTermWithCache(
        term: String,
        contexts: List<String>,
        cache: MutableMap<String, ExpandedTerm>
    ): ExpandedTerm =
        cache.getOrPut(term) { expandJsonLdTerm(term, contexts) }

    fun expandJsonLdTerm(term: String, contexts: List<String>): String =
        when (term) {
            // avoid an expensive expansion operation for well-known terms from the Core Context
            NGSILD_ID_TERM -> JSONLD_ID_KW
            NGSILD_TYPE_TERM -> JSONLD_TYPE_KW
            NGSILD_SCOPE_TERM -> NGSILD_SCOPE_IRI
            else -> try {
                val expandedNodes = JsonLdProcessor.expand(mapOf(term to emptyMap<String, Any>()), contexts)
                (expandedNodes.firstOrNull() as? Map<String, Any>)?.keys?.first() ?: term
            } catch (e: JsonLdException) {
                logger.error("Unable to expand term $term with context $contexts: ${e.message}")
                throw e.toAPIException()
            }
        }

    suspend fun expandJsonLdFragment(fragment: Map<String, Any>, contexts: List<String>): Map<String, List<Any>> =
        doJsonLdExpansion(fragment, contexts) as Map<String, List<Any>>

    fun expandGeoPropertyFragment(fragment: Map<String, Any>, contexts: List<String>): Map<String, List<Any>> =
        // as it is called from a non-corouting context (when building temporal entities), wrap it in a blocking call
        runBlocking {
            doJsonLdExpansion(fragment, contexts, doGeoPropertyTransformation = false) as Map<String, List<Any>>
        }

    suspend fun expandJsonLdFragment(fragment: String, contexts: List<String>): Map<String, List<Any>> =
        expandJsonLdFragment(fragment.deserializeAsMap(), contexts)

    suspend fun expandAttribute(
        fragment: String,
        contexts: List<String>
    ): ExpandedAttribute =
        (expandJsonLdFragment(deserializeObject(fragment), contexts) as ExpandedAttributes).toList()[0]

    suspend fun expandAttribute(
        attributeName: String,
        attributePayload: String,
        contexts: List<String>
    ): ExpandedAttribute =
        (expandJsonLdFragment(mapOf(attributeName to deserializeAs(attributePayload)), contexts) as ExpandedAttributes)
            .toList().first()

    suspend fun expandAttribute(
        attributeName: String,
        attributePayload: Map<String, Any>,
        contexts: List<String>
    ): ExpandedAttribute =
        (expandJsonLdFragment(mapOf(attributeName to attributePayload), contexts) as ExpandedAttributes).toList()[0]

    suspend fun expandAttributes(
        fragment: String,
        contexts: List<String>
    ): ExpandedAttributes =
        expandAttributes(deserializeObject(fragment), contexts)

    suspend fun expandAttributes(
        fragment: Map<String, Any>,
        contexts: List<String>
    ): ExpandedAttributes =
        doJsonLdExpansion(fragment, contexts) as ExpandedAttributes

    private suspend fun doJsonLdExpansion(
        fragment: Map<String, Any>,
        contexts: List<String>,
        doGeoPropertyTransformation: Boolean = true
    ): Map<String, Any> {
        // transform the GeoJSON value of geo properties into WKT format before JSON-LD expansion
        // since JSON-LD expansion breaks the data (e.g., flattening the lists of lists).
        // Contexts are resolved separately (see JsonLdProcessor), so drop any embedded @context
        val preparedFragment =
            if (doGeoPropertyTransformation)
                transformGeoPropertiesToWKT(fragment).minus(JSONLD_CONTEXT_KW)
            else
                fragment.minus(JSONLD_CONTEXT_KW)

        return try {
            coroutineScope.async { JsonLdProcessor.expand(preparedFragment, contexts) }
                .await()
                .firstOrNull() as? Map<String, Any>
                ?: throw BadRequestDataException(UNABLE_TO_EXPAND_PAYLOAD_MESSAGE)
        } catch (e: JsonLdException) {
            logger.error("Unable to expand fragment with context $contexts: ${e.message}")
            throw e.toAPIException(e.cause?.cause?.message)
        }
    }

    fun checkJsonldContext(context: URI): Either<APIException, Unit> = either {
        return try {
            JsonLdProcessor.loadContext(context)
            Unit.right()
        } catch (e: LoaderException) {
            e.toAPIException(e.cause?.cause?.message).left()
        } catch (e: IllegalArgumentException) {
            BadRequestDataException(e.cause?.message ?: contextInvalidMessage(context.toString())).left()
        }
    }

    private fun transformGeoPropertiesToWKT(compacted: Map<String, Any>): Map<String, Any> =
        compacted.convertGeoProperties(COMPACTED_ENTITY_CORE_MEMBERS) { geoProperty ->
            // a missing value is reported by the validation of the GeoProperty, after expansion
            val geoPropertyValue = geoProperty[NGSILD_VALUE_TERM] ?: return@convertGeoProperties geoProperty
            geoProperty.plus(NGSILD_VALUE_TERM to geoPropertyToWKTOrNull(geoPropertyValue))
        }

    private fun geoPropertyToWKTOrNull(geoPropertyValue: Any): String =
        when (geoPropertyValue) {
            NGSILD_NULL -> NGSILD_NULL
            is Map<*, *> -> throwingGeoJsonToWkt(geoPropertyValue as Map<String, Any>)
            else -> throw BadRequestDataException(geoPropertyValueNotGeoJsonMessage(geoPropertyValue.toString()))
        }

    private fun restoreGeoPropertiesFromWKT(compacted: Map<String, Any>): Map<String, Any> =
        compacted.convertGeoProperties(COMPACTED_ENTITY_CORE_MEMBERS) { geoProperty ->
            // in case of an aggregated or temporalValues query, there is no "value" member
            val wktValue = geoProperty[NGSILD_VALUE_TERM] as? String ?: return@convertGeoProperties geoProperty
            geoProperty.plus(NGSILD_VALUE_TERM to wktToGeoJson(wktValue))
        }

    /**
     * Apply [convert] to every GeoProperty, including sub-attributes at any depth.
     * Value members (value, json, ...) are never searched for nested GeoProperties.
     */
    private fun Map<String, Any>.convertGeoProperties(
        skippedKeys: Set<String>,
        convert: (Map<String, Any>) -> Map<String, Any>
    ): Map<String, Any> =
        mapValues { (key, value) ->
            when {
                key in skippedKeys -> value
                value is Map<*, *> -> (value as Map<String, Any>).convertGeoInstance(convert)
                // multi-instance attribute or history of an attribute
                value is List<*> -> value.map {
                    if (it is Map<*, *>) (it as Map<String, Any>).convertGeoInstance(convert) else it
                }
                else -> value
            }
        }

    private fun Map<String, Any>.convertGeoInstance(
        convert: (Map<String, Any>) -> Map<String, Any>
    ): Map<String, Any> =
        (if (this[NGSILD_TYPE_TERM] == NGSILD_GEOPROPERTY_TERM) convert(this) else this)
            .convertGeoProperties(COMPACTED_ATTRIBUTES_TERMS, convert)

    fun compactEntity(
        expandedEntity: ExpandedEntity,
        contexts: List<String>
    ): CompactedEntity =
        JsonLdProcessor.compact(expandedEntity.members, contexts)
            .let(::restoreGeoPropertiesFromWKT)
            .plus(JSONLD_CONTEXT_KW to (contexts.singleOrNull() ?: contexts))

    fun compactEntities(
        entities: List<ExpandedEntity>,
        contexts: List<String>
    ): List<CompactedEntity> =
        entities.map { compactEntity(it, contexts) }

    fun compactTerms(terms: List<ExpandedTerm>, contexts: List<String>): List<String> =
        terms.map {
            compactTerm(it, contexts)
        }

    /**
     * Compact a term (type, attribute name, ...) using the provided context.
     */
    fun compactTerm(term: String, contexts: List<String>): String =
        JsonLdProcessor.compact(mapOf(term to emptyMap<String, Any>()), contexts)
            .keys
            .firstOrNull() ?: term

    /**
     * Compact a term using the provided context, memoizing the result in the caller-provided cache so a term
     * repeated across a batch is only compacted once.
     */
    fun compactTermWithCache(
        term: ExpandedTerm,
        contexts: List<String>,
        cache: MutableMap<ExpandedTerm, String>
    ): String =
        cache.getOrPut(term) { compactTerm(term, contexts) }

    fun compactAttribute(
        attribute: ExpandedAttributes,
        contexts: List<String>
    ): Map<String, CompactedAttributeInstance> =
        JsonLdProcessor.compact(attribute, contexts)
            .let(::restoreGeoPropertiesFromWKT)
            .mapValues { it.value as CompactedAttributeInstance }

    /**
     * Build the expanded payload of a property.
     *
     * The returned value is the following:
     *
     * [
     *   {
     *     "@type": [
     *       "https://uri.etsi.org/ngsi-ld/Property"
     *     ],
     *     "https://uri.etsi.org/ngsi-ld/hasValue": [
     *       {
     *         "@value": "Hop"
     *       }
     *     ]
     *   }
     * ]
     */
    fun buildExpandedPropertyValue(value: Any): ExpandedAttributeInstances =
        listOf(
            mapOf(
                JSONLD_TYPE_KW to listOf(NGSILD_PROPERTY_TYPE.uri),
                NGSILD_PROPERTY_VALUE to listOf(mapOf(JSONLD_VALUE_KW to value))
            )
        )

    /**
     * Build the expanded payload of a property whose value is an object.
     *
     * The returned value is the following:
     *
     * [
     *   {
     *     "@type": [
     *       "https://uri.etsi.org/ngsi-ld/Property"
     *     ],
     *     "https://uri.etsi.org/ngsi-ld/hasValue": [
     *       {
     *         "https://ontology.eglobalmark.com/authorization#kind": [
     *              {
     *                  "@value": "kind"
     *               }
     *         ],
     *         "https://ontology.eglobalmark.com/authorization#username": [
     *              {
     *                  "@value": "username"
     *              }
     *         ]
     *       }
     *     ]
     *   }
     * ]
     */
    suspend fun buildExpandedPropertyMapValue(
        value: Map<String, String>,
        contexts: List<String>
    ): ExpandedAttributeInstances =
        listOf(
            mapOf(
                JSONLD_TYPE_KW to listOf(NGSILD_PROPERTY_TYPE.uri),
                NGSILD_PROPERTY_VALUE to listOf(
                    expandJsonLdFragment(value, contexts)
                )
            )
        )

    /**
     * Build the expanded payload of a relationship.
     *
     * The returned value is the following:
     *
     * [
     *   {
     *     "https://uri.etsi.org/ngsi-ld/hasObject": [
     *       {
     *         "@id": "urn:ngsi-ld:Entity02"
     *       }
     *     ],
     *     "@type": [
     *       "https://uri.etsi.org/ngsi-ld/Relationship"
     *     ]
     *   }
     * ]
     */
    fun buildExpandedRelationshipValue(value: URI): ExpandedAttributeInstances =
        listOf(
            mapOf(
                JSONLD_TYPE_KW to listOf(NGSILD_RELATIONSHIP_TYPE.uri),
                NGSILD_RELATIONSHIP_OBJECT to listOf(mapOf(JSONLD_ID_KW to value.toString()))
            )
        )

    /**
     * Build the expanded payload of a non-reified temporal property (createdAt, modifiedAt,...).
     *
     * The returned value is the following:
     *
     * [
     *   {
     *     "@type": "https://uri.etsi.org/ngsi-ld/DateTime",
     *     "@value": "2022-12-01T00:00:00Z"
     *   }
     * ]
     */
    fun buildNonReifiedTemporalValue(value: ZonedDateTime): ExpandedNonReifiedPropertyValue =
        listOf(
            mapOf(
                JSONLD_TYPE_KW to NGSILD_DATE_TIME_TYPE,
                JSONLD_VALUE_KW to value.toNgsiLdFormat()
            )
        )

    /**
     * Build the expanded payload of a non-reified core property.
     *
     * The returned value is the following:
     *
     * [
     *   {
     *     "@id": "urn:ngsi-ld:Dataset:01"
     *   }
     * ]
     */
    fun buildNonReifiedPropertyValue(value: String): ExpandedNonReifiedPropertyValue =
        listOf(
            mapOf(JSONLD_ID_KW to value)
        )

    fun <T> buildExpandedTemporalValue(
        values: List<T>,
        transform: (T) -> List<Any>
    ): List<Map<String, List<Any>>> =
        listOf(
            mapOf(
                JSONLD_LIST_KW to values.map { value ->
                    mapOf(JSONLD_LIST_KW to transform(value))
                }
            )
        )
}
