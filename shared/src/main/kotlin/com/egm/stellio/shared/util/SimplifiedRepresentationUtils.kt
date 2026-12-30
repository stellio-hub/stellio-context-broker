package com.egm.stellio.shared.util

import com.egm.stellio.shared.model.AttributeTypeTerms
import com.egm.stellio.shared.model.COMPACTED_ENTITY_CORE_MEMBERS
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.JSONLD_NONE_KW
import com.egm.stellio.shared.model.NGSILD_TYPE_TERM
import com.egm.stellio.shared.model.getAttributeType
import com.egm.stellio.shared.util.ConciseRepresentationUtils.normalizeAttributeFragment
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdTerm

object SimplifiedRepresentationUtils {

    // their simplified representation is an object holding their value member, e.g. { "json": ... }, whereas the
    // simplified representation of a Property is its value, even if it is an object (TS 104 175 §5.3.2.4)
    private val TYPES_SIMPLIFIED_AS_OBJECT = setOf(
        AttributeTypeTerms.LANGUAGEPROPERTY,
        AttributeTypeTerms.JSONPROPERTY,
        AttributeTypeTerms.VOCABPROPERTY
    )

    /**
     * Normalizes the Attributes of a fragment that already exist in the entity (default instance), keeping their
     * type (TS 104 175 §10.2.9.4). The other Attributes are left as they are.
     */
    fun normalizeSimplifiedEntityFragment(
        fragment: Map<String, Any>,
        existingEntity: ExpandedEntity,
        contexts: List<String>,
        simplified: Boolean,
        lang: String?
    ): Map<String, Any> =
        fragment.mapValues { (key, value) ->
            if (COMPACTED_ENTITY_CORE_MEMBERS.contains(key)) value
            else existingEntity.getAttribute(expandJsonLdTerm(key, contexts), null)
                ?.getAttributeType()
                ?.takeIf { simplified || it == AttributeTypeTerms.LANGUAGEPROPERTY && value.isLanguageString() }
                ?.let { normalizeSimplifiedAttributeFragment(it, value, lang) }
                ?: value
        }

    // without lang, a LanguageProperty string is the value of no language (@none)
    fun normalizeSimplifiedAttributeFragment(
        attributeType: AttributeTypeTerms,
        value: Any,
        lang: String?
    ): Map<String, Any> =
        when (attributeType) {
            AttributeTypeTerms.LANGUAGEPROPERTY if value.isLanguageString() ->
                mapOf(
                    NGSILD_TYPE_TERM to attributeType.typeTerm,
                    attributeType.valueTerm to mapOf((lang ?: JSONLD_NONE_KW) to value)
                )
            in TYPES_SIMPLIFIED_AS_OBJECT if value is Map<*, *> && value.containsKey(attributeType.valueTerm) ->
                (value as Map<String, Any>).plus(NGSILD_TYPE_TERM to attributeType.typeTerm)
            // the concise normalization turns the URIs of objectList into objects
            AttributeTypeTerms.LISTRELATIONSHIP ->
                normalizeAttributeFragment(mapOf(attributeType.valueTerm to value))
            else -> mapOf(NGSILD_TYPE_TERM to attributeType.typeTerm, attributeType.valueTerm to value)
        }

    private fun Any.isLanguageString(): Boolean =
        this is String || this is List<*> && this.isNotEmpty() && this.all { it is String }
}
