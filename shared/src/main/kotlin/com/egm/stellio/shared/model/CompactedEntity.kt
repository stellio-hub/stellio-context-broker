package com.egm.stellio.shared.model

import arrow.core.Either
import arrow.core.left
import arrow.core.mapValuesNotNull
import arrow.core.right
import com.egm.stellio.shared.model.AttributeTypeTerms.GEOPROPERTY
import com.egm.stellio.shared.model.AttributeTypeTerms.JSONPROPERTY
import com.egm.stellio.shared.model.AttributeTypeTerms.LANGUAGEPROPERTY
import com.egm.stellio.shared.model.AttributeTypeTerms.LISTPROPERTY
import com.egm.stellio.shared.model.AttributeTypeTerms.LISTRELATIONSHIP
import com.egm.stellio.shared.model.AttributeTypeTerms.PROPERTY
import com.egm.stellio.shared.model.AttributeTypeTerms.RELATIONSHIP
import com.egm.stellio.shared.model.AttributeTypeTerms.VOCABPROPERTY
import com.egm.stellio.shared.queryparameter.QueryParameter
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.NO_ENTITY_MEMBER_AFTER_PROJECTION_MESSAGE
import com.egm.stellio.shared.util.FEATURES_PROPERTY_TERM
import com.egm.stellio.shared.util.FEATURE_COLLECTION_TYPE
import com.egm.stellio.shared.util.FEATURE_TYPE
import com.egm.stellio.shared.util.GEOMETRY_PROPERTY_TERM
import com.egm.stellio.shared.util.PROPERTIES_PROPERTY_TERM
import com.egm.stellio.shared.util.toUri
import java.net.URI
import java.util.Locale

typealias CompactedEntity = Map<String, Any>
typealias CompactedAttributeInstance = Map<String, Any>
typealias CompactedAttributeInstances = List<CompactedAttributeInstance>

val JSONLD_COMPACTED_ATTRIBUTE_CORE_MEMBERS =
    setOf(
        NGSILD_TYPE_TERM,
        NGSILD_VALUE_TERM,
        NGSILD_OBJECT_TERM,
        NGSILD_RELATIONSHIP_OBJECT_TYPE_TERM,
        NGSILD_JSON_TERM,
        NGSILD_VOCAB_TERM,
        NGSILD_LANGUAGEMAP_TERM,
        NGSILD_LISTPROPERTY_VALUE_LIST_TERM,
        NGSILD_LISTRELATIONSHIP_OBJECT_LIST_TERM,
        NGSILD_UNIT_CODE_TERM,
        NGSILD_VALUE_TYPE_TERM,
        NGSILD_DATASET_ID_TERM,
        NGSILD_CREATED_AT_TERM,
        NGSILD_MODIFIED_AT_TERM,
        NGSILD_OBSERVED_AT_TERM
    )

fun CompactedEntity.getRelationshipsNamesWithObjects(): Map<String, Set<URI>> =
    this.mapValues { entry ->
        applyAttributeTransformation(
            entry,
            { value ->
                if (value[NGSILD_TYPE_TERM] == NGSILD_RELATIONSHIP_TERM)
                    value.getRelationshipObjectIds().map { it.toUri() }.toSet()
                else if (value[NGSILD_TYPE_TERM] == NGSILD_LISTRELATIONSHIP_TERM)
                    value.getListRelationshipObjectIds().map { it.toUri() }.toSet()
                else emptySet()
            },
            { values ->
                values.flatMap { attributeInstance ->
                    if (attributeInstance[NGSILD_TYPE_TERM] == NGSILD_RELATIONSHIP_TERM)
                        attributeInstance.getRelationshipObjectIds()
                    else if (attributeInstance[NGSILD_TYPE_TERM] == NGSILD_LISTRELATIONSHIP_TERM)
                        attributeInstance.getListRelationshipObjectIds()
                    else emptyList()
                }.map { it.toUri() }.toSet()
            }
        )
    }.mapValuesNotNull { it.value as? Set<URI> }
        .filter { it.value.isNotEmpty() }

fun List<CompactedEntity>.getRelationshipsNamesWithObjects(): Map<String, Set<URI>> =
    this.map { it.getRelationshipsNamesWithObjects() }.fold(emptyMap()) { acc, value ->
        (acc.keys + value.keys).associateWith {
            (acc[it] ?: emptySet()).plus(value[it] ?: emptySet())
        }
    }

/**
 * Returns the objects of Relationships and ListRelationships annotated with an objectType and their declared types.
 *
 * As per TS 104 175 §7.7.1, these are the only non locally stored entities that can be retrieved as Linked Entities.
 */
fun List<CompactedEntity>.getRelationshipsObjectsWithObjectTypes(): Map<URI, Set<String>> =
    this.flatMap { it.getAttributeInstances() }
        .filter { it[NGSILD_TYPE_TERM] in setOf(NGSILD_RELATIONSHIP_TERM, NGSILD_LISTRELATIONSHIP_TERM) }
        .flatMap { relationship ->
            val objectTypes = relationship.getRelationshipObjectTypes()
            val objectIds = if (relationship[NGSILD_TYPE_TERM] == NGSILD_LISTRELATIONSHIP_TERM)
                relationship.getListRelationshipObjectIds()
            else relationship.getRelationshipObjectIds()
            objectIds.map { objectId -> objectId.toUri() to objectTypes }
        }
        .groupBy({ (objectId, _) -> objectId }, { (_, objectTypes) -> objectTypes })
        .mapValues { (_, objectTypes) -> objectTypes.flatten().toSet() }
        .filterValues { it.isNotEmpty() }

// all the instances of the attributes of an entity (single and multi-instance attributes), core members excluded
fun CompactedEntity.getAttributeInstances(): List<CompactedAttributeInstance> =
    this.filterKeys { !COMPACTED_ENTITY_CORE_MEMBERS.contains(it) }
        .values
        .flatMap { value ->
            when (value) {
                is Map<*, *> -> listOf(value as CompactedAttributeInstance)
                is List<*> -> value.filterIsInstance<Map<*, *>>().map { it as CompactedAttributeInstance }
                else -> emptyList()
            }
        }

private fun CompactedAttributeInstance.getRelationshipObjectTypes(): List<String> =
    when (val objectType = this[NGSILD_RELATIONSHIP_OBJECT_TYPE_TERM]) {
        is String -> listOf(objectType)
        is List<*> -> objectType.filterIsInstance<String>()
        else -> emptyList()
    }

private fun CompactedAttributeInstance.applyInlineLinkedEntity(
    linkedEntityFor: (String) -> CompactedEntity?
): CompactedAttributeInstance =
    when (this[NGSILD_TYPE_TERM]) {
        NGSILD_RELATIONSHIP_TERM -> {
            this.getRelationshipObjectIds()
                .mapNotNull { linkedEntityFor(it) }
                .let {
                    when (it.size) {
                        0 -> this
                        1 -> this.plus(NGSILD_ENTITY_TERM to it.first())
                        else -> this.plus(NGSILD_ENTITY_TERM to it)
                    }
                }
        }

        NGSILD_LISTRELATIONSHIP_TERM -> {
            this.getListRelationshipObjectIds()
                .mapNotNull { linkedEntityFor(it) }
                .let {
                    if (it.isEmpty()) this
                    else this.plus(NGSILD_ENTITY_LIST_TERM to it)
                }
        }

        else -> this
    }

fun CompactedEntity.inlineLinkedEntities(linkedEntities: Map<String, CompactedEntity>): CompactedEntity =
    this.inlineLinkedEntities { _, objectId -> linkedEntities[objectId] }

/**
 * Inline the linked entity returned by [linkedEntityFor] for each (Relationship name, object id) pair.
 */
fun CompactedEntity.inlineLinkedEntities(
    linkedEntityFor: (String, String) -> CompactedEntity?
): CompactedEntity =
    this.mapValues { entry ->
        val linkedEntityForObject = { objectId: String -> linkedEntityFor(entry.key, objectId) }
        applyAttributeTransformation(
            entry,
            { value -> value.applyInlineLinkedEntity(linkedEntityForObject) },
            { values -> values.map { it.applyInlineLinkedEntity(linkedEntityForObject) } }
        )
    }

fun List<CompactedEntity>.inlineLinkedEntities(linkedEntities: Map<String, CompactedEntity>): List<CompactedEntity> =
    this.map { it.inlineLinkedEntities(linkedEntities) }

fun CompactedEntity.filterPickAndOmit(pick: Set<String>, omit: Set<String>): Either<APIException, CompactedEntity> =
    this.filterKeys {
        pick.isEmpty() || pick.plus(COMPACTED_ENTITY_MINIMAL_MEMBERS).contains(it)
    }.filterKeys {
        !omit.contains(it)
    }.let {
        if (it.all { entry -> COMPACTED_ENTITY_MINIMAL_MEMBERS.contains(entry.key) })
            ResourceNotFoundException(NO_ENTITY_MEMBER_AFTER_PROJECTION_MESSAGE).left()
        else it.right()
    }

fun List<CompactedEntity>.filterPickAndOmit(pick: Set<String>, omit: Set<String>): List<CompactedEntity> =
    this.map {
        it.filterPickAndOmit(pick, omit).fold({ emptyMap() }, { it })
    }.filter {
        it.isNotEmpty()
    }

fun CompactedEntity.toSimplifiedAttributes(): Map<String, Any> =
    this.mapValues { entry ->
        applyAttributeTransformation(entry, ::simplifyAttribute, ::simplifyMultiInstanceAttribute)
    }

private fun simplifyMultiInstanceAttribute(
    value: List<Map<String, Any>>
): Map<String, Map<String, Any>> {
    val datasetIds = value.map {
        val datasetId = it[NGSILD_DATASET_ID_TERM] as? String ?: JSONLD_NONE_KW
        val datasetValue: Any = simplifyAttribute(it)
        Pair(datasetId, datasetValue)
    }
    return mapOf(NGSILD_DATASET_TERM to datasetIds.toMap())
}

private fun simplifyAttribute(value: Map<String, Any>): Any {
    val attributeTypeTerms = AttributeTypeTerms.forTypeTerm(value[NGSILD_TYPE_TERM] as String)!!
    return when (attributeTypeTerms) {
        PROPERTY, GEOPROPERTY -> value.getOrDefault(NGSILD_VALUE_TERM, value)
        RELATIONSHIP -> {
            when (val linkedEntity = value[NGSILD_ENTITY_TERM]) {
                is Map<*, *> -> (linkedEntity as CompactedEntity).toSimplifiedAttributes()
                is List<*> -> linkedEntity.map { (it as CompactedEntity).toSimplifiedAttributes() }
                else -> value.getOrDefault(NGSILD_OBJECT_TERM, value)
            }
        }
        JSONPROPERTY -> mapOf(NGSILD_JSON_TERM to value.getOrDefault(NGSILD_JSON_TERM, value))
        LANGUAGEPROPERTY -> mapOf(NGSILD_LANGUAGEMAP_TERM to value.getOrDefault(NGSILD_LANGUAGEMAP_TERM, value))
        VOCABPROPERTY -> mapOf(NGSILD_VOCAB_TERM to value.getOrDefault(NGSILD_VOCAB_TERM, value))
        LISTPROPERTY -> value[NGSILD_LISTPROPERTY_VALUE_LIST_TERM] ?: value
        LISTRELATIONSHIP -> {
            val linkedEntities = value[NGSILD_ENTITY_LIST_TERM]
            if (linkedEntities is List<*>)
                linkedEntities.map { (it as CompactedEntity).toSimplifiedAttributes() }
            else value.getListRelationshipObjectIds()
        }
    }
}

fun CompactedEntity.toConciseAttributes(): Map<String, Any> =
    this.mapValues { entry ->
        applyAttributeTransformation(
            entry,
            ::conciseAttribute,
            { values -> values.map { conciseAttribute(it, true) } }
        )
    }

private fun conciseAttribute(value: Map<String, Any>, isMultiInstanceAttribute: Boolean = false): Any =
    value.minus(NGSILD_TYPE_TERM)
        .mapValues { (key, value) ->
            when {
                key == NGSILD_ENTITY_LIST_TERM && value is List<*> ->
                    value.map { (it as CompactedEntity).toConciseAttributes() }
                !JSONLD_COMPACTED_ATTRIBUTE_CORE_MEMBERS.contains(key) ->
                    conciseAttribute(value as Map<String, Any>)
                else -> value
            }
        }.let {
            when (value[NGSILD_TYPE_TERM] as String) {
                PROPERTY.typeTerm, GEOPROPERTY.typeTerm ->
                    if (it.keys == setOf(NGSILD_VALUE_TERM) && !isMultiInstanceAttribute)
                        it[NGSILD_VALUE_TERM]!!
                    else it
                LISTRELATIONSHIP.typeTerm ->
                    it.mapValues { (key, value) ->
                        if (key == NGSILD_LISTRELATIONSHIP_OBJECT_LIST_TERM && value is List<*>)
                            value.map { (it as? Map<*, *>)?.get(NGSILD_OBJECT_TERM) ?: it }
                        else value
                    }
                else -> it
            }
        }

private fun CompactedAttributeInstance.getRelationshipObjectIds(): List<String> =
    when (val relationshipObject = this[NGSILD_OBJECT_TERM]) {
        is String -> listOf(relationshipObject)
        is List<*> -> relationshipObject as List<String>
        else -> emptyList()
    }

private fun CompactedAttributeInstance.getListRelationshipObjectIds(): List<String> =
    (this[NGSILD_LISTRELATIONSHIP_OBJECT_LIST_TERM] as? List<*>)
        ?.mapNotNull { (it as? Map<*, *>)?.get(NGSILD_OBJECT_TERM) as? String }
        ?: emptyList()

fun CompactedAttributeInstance.getTypeAndValue(): Pair<String, Any?> {
    val attributeTypeTerms = AttributeTypeTerms.forTypeTerm(this[NGSILD_TYPE_TERM] as String)!!
    return when (attributeTypeTerms) {
        PROPERTY -> Pair(NGSILD_PROPERTY_TERM, this[NGSILD_VALUE_TERM])
        GEOPROPERTY -> Pair(NGSILD_GEOPROPERTY_TERM, this[NGSILD_VALUE_TERM])
        RELATIONSHIP -> Pair(NGSILD_RELATIONSHIP_TERM, this[NGSILD_OBJECT_TERM])
        JSONPROPERTY -> Pair(NGSILD_JSONPROPERTY_TERM, this[NGSILD_JSON_TERM])
        LANGUAGEPROPERTY -> Pair(NGSILD_LANGUAGEPROPERTY_TERM, this[NGSILD_LANGUAGEMAP_TERM])
        VOCABPROPERTY -> Pair(NGSILD_VOCABPROPERTY_TERM, this[NGSILD_VOCAB_TERM])
        LISTPROPERTY -> Pair(NGSILD_LISTPROPERTY_TERM, this[NGSILD_LISTPROPERTY_VALUE_LIST_TERM])
        LISTRELATIONSHIP -> Pair(NGSILD_LISTRELATIONSHIP_TERM, this[NGSILD_LISTRELATIONSHIP_OBJECT_LIST_TERM])
    }
}

fun CompactedEntity.toFilteredLanguageProperties(languageFilter: String): CompactedEntity {
    val transformationParameters = mapOf(QueryParameter.LANG.key to languageFilter)
    return this.mapValues { entry ->
        applyAttributeTransformation(
            entry,
            { filterLanguageProperty(it, transformationParameters) },
            { filterMultiInstanceLanguageProperty(it, transformationParameters) },
        )
    }
}

private fun filterMultiInstanceLanguageProperty(
    value: List<Map<String, Any>>,
    transformationParameters: Map<String, String>?
): Any =
    value.map {
        filterLanguageProperty(it, transformationParameters)
    }

private fun filterLanguageProperty(value: Map<String, Any>, transformationParameters: Map<String, String>?): Any {
    val languageFilter = transformationParameters?.get(QueryParameter.LANG.key)!!
    val attributeTypeTerms = value[NGSILD_TYPE_TERM]?.let {
        AttributeTypeTerms.forTypeTerm(value[NGSILD_TYPE_TERM] as String)
    }

    return if (attributeTypeTerms == LANGUAGEPROPERTY) {
        val localeRanges = Locale.LanguageRange.parse(languageFilter)
        val propertyLocales = (value[NGSILD_LANGUAGEMAP_TERM] as Map<String, Any>).keys.sorted()
        val bestLocaleMatch = Locale.filterTags(localeRanges, propertyLocales)
            .getOrElse(0) { _ ->
                // as the list is sorted, @none is the first in the list if it exists
                propertyLocales.first()
            }

        value.map { entry ->
            when {
                entry.key == NGSILD_TYPE_TERM ->
                    NGSILD_TYPE_TERM to NGSILD_PROPERTY_TERM
                entry.key == NGSILD_LANGUAGEMAP_TERM ->
                    NGSILD_VALUE_TERM to (value[NGSILD_LANGUAGEMAP_TERM] as Map<String, Any>)[bestLocaleMatch]
                JSONLD_COMPACTED_ATTRIBUTE_CORE_MEMBERS.contains(entry.key) ->
                    entry.key to entry.value
                else ->
                    entry.key to filterLanguageProperty(entry.value as Map<String, Any>, transformationParameters)
            }
        }.toMap()
            .plus(NGSILD_LANG_TERM to bestLocaleMatch)
    } else value.map { entry ->
        when {
            entry.key in setOf(NGSILD_ENTITY_TERM, NGSILD_ENTITY_LIST_TERM) && entry.value is Map<*, *> ->
                entry.key to (entry.value as CompactedEntity).toFilteredLanguageProperties(languageFilter)
            entry.key in setOf(NGSILD_ENTITY_TERM, NGSILD_ENTITY_LIST_TERM) && entry.value is List<*> ->
                entry.key to (entry.value as List<CompactedEntity>).map {
                    it.toFilteredLanguageProperties(languageFilter)
                }
            !JSONLD_COMPACTED_ATTRIBUTE_CORE_MEMBERS.contains(entry.key) ->
                entry.key to filterLanguageProperty(entry.value as Map<String, Any>, transformationParameters)
            else -> entry.key to entry.value
        }
    }.toMap()
}

fun CompactedEntity.toGeoJson(geometryProperty: String): Map<String, Any?> {
    val geometryAttributeContent = this[geometryProperty] as? Map<String, Any>
    // e.g., NGSI-LD Null in a deletion notification, rendered as a null geometry as per TS 104 175 §5.3.3.2
    val geometryPropertyValue = geometryAttributeContent?.let {
        if (it.containsKey(NGSILD_VALUE_TERM)) it[NGSILD_VALUE_TERM]
        else it
    } as? Map<*, *>

    return mapOf(
        NGSILD_ID_TERM to this[NGSILD_ID_TERM]!!,
        NGSILD_TYPE_TERM to FEATURE_TYPE,
        GEOMETRY_PROPERTY_TERM to geometryPropertyValue,
        PROPERTIES_PROPERTY_TERM to this.filter {
            it.key != NGSILD_ID_TERM && it.key != JSONLD_CONTEXT_KW
        }
    ).plus(this[JSONLD_CONTEXT_KW]?.let { mapOf(JSONLD_CONTEXT_KW to it) }.orEmpty())
}

fun CompactedEntity.withoutSysAttrs(sysAttrToKeep: String?): Map<String, Any> {
    val sysAttrsToRemove = NGSILD_SYSATTRS_TERMS.minus(sysAttrToKeep)
    val removeSysAttrsFromAttrInstance = { attrValue: Map<*, *> ->
        attrValue.minus(sysAttrsToRemove)
            .mapValues { entry ->
                if (entry.key in setOf(NGSILD_ENTITY_TERM, NGSILD_ENTITY_LIST_TERM)) {
                    when (val linkedEntity = entry.value) {
                        is Map<*, *> -> (linkedEntity as CompactedEntity).withoutSysAttrs(sysAttrToKeep)
                        is List<*> -> linkedEntity.map {
                            (it as CompactedEntity).withoutSysAttrs(sysAttrToKeep)
                        }
                        else -> linkedEntity
                    }
                } else entry.value
            }
    }

    return this.filter {
        // deletedAt has to be kept at entity level (but not in attributes), see TS 104 175 §10.5.7
        !sysAttrsToRemove.minus(NGSILD_DELETED_AT_TERM).contains(it.key)
    }.mapValues {
        when (it.value) {
            is Map<*, *> -> removeSysAttrsFromAttrInstance(it.value as Map<*, *>)
            is List<*> -> (it.value as List<*>).map { valueInstance ->
                if (valueInstance is Map<*, *>)
                    removeSysAttrsFromAttrInstance(valueInstance)
                // we keep @context value as it is (List<String>)
                else valueInstance
            }
            else -> it.value
        }
    }
}

/**
 * Create the final representation of the entity, taking into account the options parameter and the Accept header.
 *
 * As a GeoJSON representation may have a null value for a key, returns a Map<String, Any?> instead of CompactedEntity.
 */
fun CompactedEntity.toFinalRepresentation(
    ngsiLdDataRepresentation: NgsiLdDataRepresentation
): Map<String, Any?> =
    this.let {
        if (!ngsiLdDataRepresentation.includeSysAttrs) it.withoutSysAttrs(ngsiLdDataRepresentation.timeproperty)
        else it
    }.let {
        if (ngsiLdDataRepresentation.languageFilter != null)
            it.toFilteredLanguageProperties(ngsiLdDataRepresentation.languageFilter)
        else it
    }.let {
        when (ngsiLdDataRepresentation.attributeRepresentation) {
            AttributeRepresentation.SIMPLIFIED -> it.toSimplifiedAttributes()
            AttributeRepresentation.CONCISE -> it.toConciseAttributes()
            AttributeRepresentation.NORMALIZED -> it
        }
    }.let {
        when (ngsiLdDataRepresentation.entityRepresentation) {
            EntityRepresentation.GEO_JSON ->
                // geometryProperty is not null when GeoJSON representation is asked (defaults to location)
                it.toGeoJson(ngsiLdDataRepresentation.geometryProperty!!)
            EntityRepresentation.JSON -> it.minus(JSONLD_CONTEXT_KW)
            EntityRepresentation.JSON_LD -> it
        }
    }

/**
 * Create the final representation of a list of entities, taking into account the options parameter
 * and the Accept header.
 *
 * For a GeoJSON representation, the result is a map containing a list of GeoJson objects.
 */
fun List<CompactedEntity>.toFinalRepresentation(
    ngsiLdDataRepresentation: NgsiLdDataRepresentation
): Any =
    this.map {
        it.toFinalRepresentation(ngsiLdDataRepresentation)
    }.let {
        if (ngsiLdDataRepresentation.entityRepresentation == EntityRepresentation.GEO_JSON) {
            mapOf(
                NGSILD_TYPE_TERM to FEATURE_COLLECTION_TYPE,
                FEATURES_PROPERTY_TERM to it
            )
        } else it
    }

enum class AttributeTypeTerms(val typeTerm: String, val valueTerm: String) {
    PROPERTY(NGSILD_PROPERTY_TERM, NGSILD_VALUE_TERM),
    RELATIONSHIP(NGSILD_RELATIONSHIP_TERM, NGSILD_OBJECT_TERM),
    GEOPROPERTY(NGSILD_GEOPROPERTY_TERM, NGSILD_VALUE_TERM),
    JSONPROPERTY(NGSILD_JSONPROPERTY_TERM, NGSILD_JSON_TERM),
    LANGUAGEPROPERTY(NGSILD_LANGUAGEPROPERTY_TERM, NGSILD_LANGUAGEMAP_TERM),
    VOCABPROPERTY(NGSILD_VOCABPROPERTY_TERM, NGSILD_VOCAB_TERM),
    LISTPROPERTY(NGSILD_LISTPROPERTY_TERM, NGSILD_LISTPROPERTY_VALUE_LIST_TERM),
    LISTRELATIONSHIP(NGSILD_LISTRELATIONSHIP_TERM, NGSILD_LISTRELATIONSHIP_OBJECT_LIST_TERM);

    companion object {
        fun forTypeTerm(typeTerm: String): AttributeTypeTerms? =
            entries.find { it.typeTerm == typeTerm }

        fun forExpandedType(expandedType: String): AttributeTypeTerms? =
            entries.find { NGSILD_PREFIX + it.typeTerm == expandedType }
    }
}

fun applyAttributeTransformation(
    entry: Map.Entry<String, Any>,
    onSingleInstance: (Map<String, Any>) -> Any,
    onMultiInstance: (List<Map<String, Any>>) -> Any
): Any =
    when {
        COMPACTED_ENTITY_CORE_MEMBERS.contains(entry.key) -> entry.value
        // an attribute with a single instance
        entry.value is Map<*, *> -> onSingleInstance(entry.value as Map<String, Any>)
        // an attribute with multiple instances
        entry.value is List<*> -> onMultiInstance(entry.value as List<Map<String, Any>>)
        // should not happen... just return the value
        else -> entry.value
    }
