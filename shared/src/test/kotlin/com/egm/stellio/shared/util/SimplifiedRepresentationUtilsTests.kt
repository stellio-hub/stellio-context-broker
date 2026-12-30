package com.egm.stellio.shared.util

import com.egm.stellio.shared.model.AttributeTypeTerms
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.util.SimplifiedRepresentationUtils.normalizeSimplifiedAttributeFragment
import com.egm.stellio.shared.util.SimplifiedRepresentationUtils.normalizeSimplifiedEntityFragment
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class SimplifiedRepresentationUtilsTests {

    private val entityId = "urn:ngsi-ld:BeeHive:TESTC"

    @Test
    fun `normalizeSimplifiedEntityFragment should keep the type of the existing attributes`() = runTest {
        val fragment = normalizeSimplifiedEntityFragment(
            mapOf(
                "id" to entityId,
                "name" to "BerlinBeehive",
                "connectsTo" to "urn:ngsi-ld:Beekeeper:Lena",
                "street" to "Koningsplein",
                "newAttribute" to "a new value"
            ),
            gimmeExistingEntity(),
            APIC_COMPOUND_CONTEXTS,
            simplified = true,
            lang = "nl"
        )

        assertEquals(
            mapOf(
                "id" to entityId,
                "name" to mapOf("type" to "Property", "value" to "BerlinBeehive"),
                "connectsTo" to mapOf("type" to "Relationship", "object" to "urn:ngsi-ld:Beekeeper:Lena"),
                "street" to mapOf("type" to "LanguageProperty", "languageMap" to mapOf("nl" to "Koningsplein")),
                "newAttribute" to "a new value"
            ),
            fragment
        )
    }

    @Test
    fun `normalizeSimplifiedEntityFragment should only change a LanguageProperty string if not simplified`() = runTest {
        val fragment = normalizeSimplifiedEntityFragment(
            mapOf("name" to "BerlinBeehive", "street" to "Koningsplein"),
            gimmeExistingEntity(),
            APIC_COMPOUND_CONTEXTS,
            simplified = false,
            lang = "nl"
        )

        assertEquals(
            mapOf(
                "name" to "BerlinBeehive",
                "street" to mapOf("type" to "LanguageProperty", "languageMap" to mapOf("nl" to "Koningsplein"))
            ),
            fragment
        )
    }

    @Test
    fun `normalizeSimplifiedAttributeFragment should keep the type of a Property, a GeoProperty and a Relationship`() {
        val point = mapOf("type" to "Point", "coordinates" to listOf(2.35, 48.85))
        assertEquals(
            mapOf("type" to "Property", "value" to "Notre-Dame"),
            normalizeSimplifiedAttributeFragment(AttributeTypeTerms.PROPERTY, "Notre-Dame", null)
        )
        assertEquals(
            mapOf("type" to "GeoProperty", "value" to point),
            normalizeSimplifiedAttributeFragment(AttributeTypeTerms.GEOPROPERTY, point, null)
        )
        assertEquals(
            mapOf("type" to "Relationship", "object" to "urn:ngsi-ld:City:Madrid"),
            normalizeSimplifiedAttributeFragment(AttributeTypeTerms.RELATIONSHIP, "urn:ngsi-ld:City:Madrid", null)
        )
    }

    @Test
    fun `normalizeSimplifiedAttributeFragment should give the string of a LanguageProperty to the language of lang`() {
        assertEquals(
            mapOf("type" to "LanguageProperty", "languageMap" to mapOf("nl" to "Koningsplein")),
            normalizeSimplifiedAttributeFragment(AttributeTypeTerms.LANGUAGEPROPERTY, "Koningsplein", "nl")
        )
        assertEquals(
            mapOf("type" to "LanguageProperty", "languageMap" to mapOf("@none" to "Koningsplein")),
            normalizeSimplifiedAttributeFragment(AttributeTypeTerms.LANGUAGEPROPERTY, "Koningsplein", null)
        )
    }

    @Test
    fun `normalizeSimplifiedAttributeFragment should keep the languageMap or json member given in the value`() {
        assertEquals(
            mapOf("type" to "LanguageProperty", "languageMap" to mapOf("fr" to "Place Royale")),
            normalizeSimplifiedAttributeFragment(
                AttributeTypeTerms.LANGUAGEPROPERTY,
                mapOf("languageMap" to mapOf("fr" to "Place Royale")),
                "nl"
            )
        )
        assertEquals(
            mapOf("type" to "JsonProperty", "json" to mapOf("id" to "85a6cc52")),
            normalizeSimplifiedAttributeFragment(
                AttributeTypeTerms.JSONPROPERTY,
                mapOf("json" to mapOf("id" to "85a6cc52")),
                null
            )
        )
        assertEquals(
            mapOf("type" to "JsonProperty", "json" to mapOf("id" to "85a6cc52")),
            normalizeSimplifiedAttributeFragment(AttributeTypeTerms.JSONPROPERTY, mapOf("id" to "85a6cc52"), null)
        )
    }

    @Test
    fun `normalizeSimplifiedAttributeFragment should turn the URIs of a ListRelationship into objects`() {
        assertEquals(
            mapOf(
                "type" to "ListRelationship",
                "objectList" to listOf(
                    mapOf("object" to "urn:ngsi-ld:BusStop:01"),
                    mapOf("object" to "urn:ngsi-ld:BusStop:02")
                )
            ),
            normalizeSimplifiedAttributeFragment(
                AttributeTypeTerms.LISTRELATIONSHIP,
                listOf("urn:ngsi-ld:BusStop:01", "urn:ngsi-ld:BusStop:02"),
                null
            )
        )
    }

    private suspend fun gimmeExistingEntity(): ExpandedEntity =
        expandJsonLdEntity(
            """
            {
                "id": "$entityId",
                "type": "BeeHive",
                "name": { "type": "Property", "value": "ParisBeehive12" },
                "connectsTo": { "type": "Relationship", "object": "urn:ngsi-ld:Beekeeper:Pascal" },
                "street": { "type": "LanguageProperty", "languageMap": { "fr": "Grand Place", "nl": "Grote Markt" } },
                "@context": [ "$APIC_COMPOUND_CONTEXT" ]
            }
            """.trimIndent()
        )
}
