package com.egm.stellio.shared.util

import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.ExpandedAttributeInstance
import com.egm.stellio.shared.model.ExpandedAttributes
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.JSONLD_CONTEXT_KW
import com.egm.stellio.shared.model.JSONLD_JSON_KW
import com.egm.stellio.shared.model.JSONLD_TYPE_KW
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.model.LdContextNotAvailableException
import com.egm.stellio.shared.model.NGSILD_DEFAULT_VOCAB
import com.egm.stellio.shared.model.NGSILD_JSONPROPERTY_JSON
import com.egm.stellio.shared.model.NGSILD_LOCATION_IRI
import com.egm.stellio.shared.model.NGSILD_OBSERVATION_SPACE_IRI
import com.egm.stellio.shared.model.NGSILD_PREFIX
import com.egm.stellio.shared.model.NGSILD_PROPERTY_VALUE
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.model.getAttributeFromExpandedAttributes
import com.egm.stellio.shared.model.getMemberValueAsString
import com.egm.stellio.shared.model.toNgsiLdEntity
import com.egm.stellio.shared.support.JsonLdContextServerExtension
import com.egm.stellio.shared.util.JsonLdUtils.compactAttribute
import com.egm.stellio.shared.util.JsonLdUtils.compactEntities
import com.egm.stellio.shared.util.JsonLdUtils.compactEntity
import com.egm.stellio.shared.util.JsonLdUtils.compactTerm
import com.egm.stellio.shared.util.JsonLdUtils.deleteAndReload
import com.egm.stellio.shared.util.JsonLdUtils.expandAttribute
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdEntity
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdEntitySafe
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdFragment
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdTerm
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdTermWithCache
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.extension.RegisterExtension

class JsonLdUtilsTests {

    private val geoSubAttributesPayload =
        """
        {
            "id": "urn:ngsi-ld:Device:01234",
            "type": "Device",
            "temperature": {
                "type": "Property",
                "value": 12,
                "origin": {
                    "type": "GeoProperty",
                    "value": { "type": "Point", "coordinates": [ 1, 2 ] }
                },
                "calibration": {
                    "type": "Property",
                    "value": "factory",
                    "area": {
                        "type": "GeoProperty",
                        "value": { "type": "Polygon", "coordinates": [[ [1, 1], [2, 1], [2, 2], [1, 1] ]] }
                    }
                }
            },
            "config": {
                "type": "JsonProperty",
                "json": { "mode": "auto" },
                "origin": {
                    "type": "GeoProperty",
                    "value": { "type": "Point", "coordinates": [ 3, 4 ] }
                }
            },
            "speed": [
                {
                    "type": "Property",
                    "value": 1,
                    "datasetId": "urn:ds:1",
                    "origin": {
                        "type": "GeoProperty",
                        "value": { "type": "Point", "coordinates": [ 5, 6 ] }
                    }
                },
                {
                    "type": "Property",
                    "value": 2,
                    "datasetId": "urn:ds:2",
                    "origin": {
                        "type": "GeoProperty",
                        "value": { "type": "Point", "coordinates": [ 7, 8 ] }
                    }
                }
            ]
        }
        """.trimIndent()

    @Test
    fun `expandJsonLdFragment should throw a LdContextNotAvailable exception when the context is not available`() =
        runTest {
            val rawEntity =
                """
                {
                    "id": "urn:ngsi-ld:Device:01234",
                    "type": "Device",
                    "@context": [
                        "unknownContext"
                    ]
                }
                """.trimIndent()

            val exception = assertThrows<LdContextNotAvailableException> {
                expandJsonLdFragment(rawEntity.deserializeAsMap(), listOf("unknownContext"))
            }
            assertEquals(
                "Remote context could not be loaded",
                exception.message
            )
            assertEquals(
                "Caused by: JsonLdException[LOADING_REMOTE_CONTEXT_FAILED, " +
                    "message=Context URI is not absolute [unknownContext].]",
                exception.detail
            )
        }

    @Test
    fun `expandJsonLdFragment should throw a LdContextNotAvailable exception when the context is not an HTTP URL`() =
        runTest {
            assertThrows<LdContextNotAvailableException> {
                expandJsonLdFragment(mapOf("id" to "urn:ngsi-ld:Device:01234"), listOf("ftp://stellio.test/context"))
            }
        }

    @Test
    fun `it should expand and compact values which are not of a JSON type`() = runTest {
        val dateTime = ngsiLdDateTime()
        val attribute = mapOf(
            "rel" to mapOf("type" to "Relationship", "object" to "urn:a:1".toUri(), "observedAt" to dateTime)
        )
        val serializedAttribute = serializeObject(attribute).deserializeAsMap()

        val expandedAttribute = expandJsonLdFragment(attribute, APIC_COMPOUND_CONTEXTS)
        assertEquals(expandJsonLdFragment(serializedAttribute, APIC_COMPOUND_CONTEXTS), expandedAttribute)
        assertEquals(
            serializedAttribute,
            compactAttribute(expandedAttribute as ExpandedAttributes, APIC_COMPOUND_CONTEXTS)
        )
    }

    @Test
    fun `expandJsonLdFragment should throw a BadRequestData exception when the expanded fragment is empty`() = runTest {
        val rawEntity =
            """
            {
                "@context": [
                    "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.7.jsonld"
                ]
            }
            """.trimIndent()

        val exception = assertThrows<BadRequestDataException> {
            expandJsonLdFragment(rawEntity, listOf(NGSILD_TEST_CORE_CONTEXT))
        }
        assertEquals(
            "JSON-LD payload could not be expanded",
            exception.message
        )
    }

    @Test
    fun `compactEntity should compact and return an entity`() = runTest {
        val entity =
            """
            {
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device"
            }
            """.trimIndent()
        val expectedEntity =
            """
            {
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device",
                "@context": "$NGSILD_TEST_CORE_CONTEXT"
            }
            """.trimIndent()

        val expandedEntity = expandJsonLdEntity(entity, NGSILD_TEST_CORE_CONTEXTS)
        val compactedEntity = compactEntity(expandedEntity, NGSILD_TEST_CORE_CONTEXTS)

        assertJsonPayloadsAreEqual(expectedEntity, mapper.writeValueAsString(compactedEntity))
    }

    @Test
    fun `compactEntities should compact and return a list of one entity`() = runTest {
        val entity =
            """
            {
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device"
            }
            """.trimIndent()
        val expectedEntity =
            """
            [{
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device",
                "@context": "$NGSILD_TEST_CORE_CONTEXT"
            }]
            """.trimIndent()

        val expandedEntity = expandJsonLdEntity(entity, NGSILD_TEST_CORE_CONTEXTS)
        val compactedEntities = compactEntities(listOf(expandedEntity), NGSILD_TEST_CORE_CONTEXTS)

        assertJsonPayloadsAreEqual(expectedEntity, mapper.writeValueAsString(compactedEntities))
    }

    @Test
    fun `compactEntities should compact and return a list of entities`() = runTest {
        val entity =
            """
            {
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device"
            }
            """.trimIndent()
        val expectedEntity =
            """
            [{
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device",
                "@context": "$NGSILD_TEST_CORE_CONTEXT"
            },{
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device",
                "@context": "$NGSILD_TEST_CORE_CONTEXT"
            }]
            """.trimIndent()

        val expandedEntity = expandJsonLdEntity(entity, NGSILD_TEST_CORE_CONTEXTS)
        val compactedEntities = compactEntities(listOf(expandedEntity, expandedEntity), NGSILD_TEST_CORE_CONTEXTS)

        assertJsonPayloadsAreEqual(expectedEntity, mapper.writeValueAsString(compactedEntities))
    }

    @Test
    fun `expandAttribute should expand an attribute from a fragment`() = runTest {
        val fragment =
            """
                {
                    "attribute": {
                        "type": "Property",
                        "value": "something"
                    }
                }
            """.trimIndent()

        val expandedAttribute = expandAttribute(fragment, NGSILD_TEST_CORE_CONTEXTS)
        assertEquals(NGSILD_DEFAULT_VOCAB + "attribute", expandedAttribute.first)
        assertThat(expandedAttribute.second).hasSize(1)
    }

    @Test
    fun `expandAttribute should expand an attribute from a name and a string payload`() = runTest {
        val payload =
            """
                {
                    "type": "Property",
                    "value": "something"
                }
            """.trimIndent()

        val expandedAttribute = expandAttribute("attribute", payload, NGSILD_TEST_CORE_CONTEXTS)
        assertEquals(NGSILD_DEFAULT_VOCAB + "attribute", expandedAttribute.first)
        assertThat(expandedAttribute.second).hasSize(1)
    }

    @Test
    fun `expandAttribute should expand an attribute from a name and a map payload`() = runTest {
        val payload = mapOf(
            "type" to "Property",
            "value" to "something"
        )

        val expandedAttribute = expandAttribute("attribute", payload, NGSILD_TEST_CORE_CONTEXTS)
        assertEquals(NGSILD_DEFAULT_VOCAB + "attribute", expandedAttribute.first)
        assertThat(expandedAttribute.second).hasSize(1)
    }

    @Test
    fun `expandAttribute should return the same result whether the active context is cached or freshly resolved`() =
        runTest {
            val fragment =
                """
                    {
                        "attribute": {
                            "type": "Property",
                            "value": "something"
                        }
                    }
                """.trimIndent()

            val firstExpansion = expandAttribute(fragment, NGSILD_TEST_CORE_CONTEXTS)
            val secondExpansion = expandAttribute(fragment, NGSILD_TEST_CORE_CONTEXTS)

            assertEquals(firstExpansion.first, secondExpansion.first)
            assertEquals(firstExpansion.second, secondExpansion.second)
        }

    @Test
    fun `expandAttribute should produce correct, uncorrupted results under concurrent expansion`() = runTest {
        // all share the same context list, so all hit the same cached ActiveContext concurrently -
        // this would surface any thread-safety issue in reusing it across coroutines
        val values = (1..20).map { "value-$it" }

        val expandedAttributes = values.map { value ->
            async {
                value to expandAttribute(
                    "attribute",
                    mapOf("type" to "Property", "value" to value),
                    NGSILD_TEST_CORE_CONTEXTS
                )
            }
        }.awaitAll()

        expandedAttributes.forEach { (value, expandedAttribute) ->
            assertEquals(NGSILD_DEFAULT_VOCAB + "attribute", expandedAttribute.first)
            // each concurrently-expanded attribute must reflect its own value, not another coroutine's
            assertThat(serializeObject(expandedAttribute.second)).contains(value)
        }
    }

    @Test
    fun `expandJsonLdEntitySafe should correctly transform core geoproperties`() = runTest {
        val payload =
            """
                {
                    "id": "urn:ngsi-ld:Device:01234",
                    "type": "Device",
                    "location": {
                        "type": "GeoProperty",
                        "value": {
                            "type": "Point",
                            "coordinates": [ 100.12, 0.23 ]
                        }
                    },
                    "observationSpace": {
                        "type": "GeoProperty",
                        "value": {
                            "type": "Polygon",
                            "coordinates": [[
                                [100.12, 0.23],
                                [101.12, 0.23], 
                                [101.12, 1.23],
                                [100.12, 1.23],
                                [100.12, 0.23]
                            ]]
                        }
                    }
                }
            """.trimIndent()

        val expandedEntity = expandJsonLdEntitySafe(payload.deserializeAsMap(), NGSILD_TEST_CORE_CONTEXTS)
            .shouldSucceedAndResult()

        val location = expandedEntity.getAttributes().getAttributeFromExpandedAttributes(NGSILD_LOCATION_IRI, null)
        assertNotNull(location)
        assertEquals(
            "POINT (100.12 0.23)",
            location!!.getMemberValueAsString(NGSILD_PROPERTY_VALUE)
        )

        val observationSpace = expandedEntity.getAttributes()
            .getAttributeFromExpandedAttributes(NGSILD_OBSERVATION_SPACE_IRI, null)
        assertNotNull(observationSpace)
        assertEquals(
            "POLYGON ((100.12 0.23, 101.12 0.23, 101.12 1.23, 100.12 1.23, 100.12 0.23))",
            observationSpace!!.getMemberValueAsString(NGSILD_PROPERTY_VALUE)
        )
    }

    @Test
    fun `compactEntity should correctly transform and restore core geoproperties`() = runTest {
        val payload =
            """
                {
                    "id": "urn:ngsi-ld:Device:01234",
                    "type": "Device",
                    "location": {
                        "type": "GeoProperty",
                        "value": {
                            "type": "Point",
                            "coordinates": [ 100.12, 0.23 ]
                        }
                    },
                    "observationSpace": {
                        "type": "GeoProperty",
                        "value": {
                            "type": "Polygon",
                            "coordinates": [[
                                [100.12, 0.23],
                                [101.12, 0.23], 
                                [101.12, 1.23],
                                [100.12, 1.23],
                                [100.12, 0.23]
                            ]]
                        }
                    }
                }
            """.trimIndent()

        val deserializedPayload = payload.deserializeAsMap()
        val expandedEntity = expandJsonLdEntitySafe(deserializedPayload, NGSILD_TEST_CORE_CONTEXTS)
            .shouldSucceedAndResult()
        val compactedEntity = compactEntity(expandedEntity, NGSILD_TEST_CORE_CONTEXTS)
        assertJsonPayloadsAreEqual(
            serializeObject(deserializedPayload.plus(JSONLD_CONTEXT_KW to NGSILD_TEST_CORE_CONTEXT)),
            serializeObject(compactedEntity)
        )
    }

    @Test
    fun `compactEntity should correctly transform and restore a user defined geoproperty`() = runTest {
        val payload =
            """
                {
                    "id": "urn:ngsi-ld:Device:01234",
                    "type": "Device",
                    "userDefinedGeoProperty": {
                        "type": "GeoProperty",
                        "value": {
                            "type": "Point",
                            "coordinates": [ 100.12, 0.23 ]
                        }
                    }
                }
            """.trimIndent()

        val deserializedPayload = payload.deserializeAsMap()
        val expandedEntity = expandJsonLdEntitySafe(deserializedPayload, NGSILD_TEST_CORE_CONTEXTS)
            .shouldSucceedAndResult()

        val userDefinedGeoProperty = expandedEntity.getAttributes()
            .getAttributeFromExpandedAttributes(NGSILD_DEFAULT_VOCAB + "userDefinedGeoProperty", null)
        assertNotNull(userDefinedGeoProperty)
        assertEquals(
            "POINT (100.12 0.23)",
            userDefinedGeoProperty!!.getMemberValueAsString(NGSILD_PROPERTY_VALUE)
        )

        val compactedEntity = compactEntity(expandedEntity, NGSILD_TEST_CORE_CONTEXTS)
        assertJsonPayloadsAreEqual(
            serializeObject(deserializedPayload.plus(JSONLD_CONTEXT_KW to NGSILD_TEST_CORE_CONTEXT)),
            serializeObject(compactedEntity)
        )
    }

    @Test
    fun `expandJsonLdEntitySafe should transform GeoProperty sub-attributes to WKT`() = runTest {
        val expandedEntity =
            expandJsonLdEntitySafe(geoSubAttributesPayload.deserializeAsMap(), NGSILD_TEST_CORE_CONTEXTS)
                .shouldSucceedAndResult()
        expandedEntity.toNgsiLdEntity().shouldSucceed()
        val attributes = expandedEntity.getAttributes()

        assertEquals(
            "POINT (1 2)",
            attributes.getAttributeFromExpandedAttributes(NGSILD_DEFAULT_VOCAB + "temperature", null)!!
                .getSubAttributeValue("origin")
        )
        assertEquals(
            "POINT (3 4)",
            attributes.getAttributeFromExpandedAttributes(NGSILD_DEFAULT_VOCAB + "config", null)!!
                .getSubAttributeValue("origin")
        )
        assertEquals(
            "POINT (5 6)",
            attributes.getAttributeFromExpandedAttributes(NGSILD_DEFAULT_VOCAB + "speed", "urn:ds:1".toUri())!!
                .getSubAttributeValue("origin")
        )
        assertEquals(
            "POINT (7 8)",
            attributes.getAttributeFromExpandedAttributes(NGSILD_DEFAULT_VOCAB + "speed", "urn:ds:2".toUri())!!
                .getSubAttributeValue("origin")
        )
        val nestedGeoSubAttribute = attributes
            .getAttributeFromExpandedAttributes(NGSILD_DEFAULT_VOCAB + "temperature", null)!!
            .getSubAttribute("calibration")
            .getSubAttributeValue("area")
        assertEquals("POLYGON ((1 1, 2 1, 2 2, 1 1))", nestedGeoSubAttribute)
    }

    @Test
    fun `compactEntity should restore GeoProperty sub-attributes to GeoJSON`() = runTest {
        val deserializedPayload = geoSubAttributesPayload.deserializeAsMap()
        val expandedEntity = expandJsonLdEntitySafe(deserializedPayload, NGSILD_TEST_CORE_CONTEXTS)
            .shouldSucceedAndResult()

        val compactedEntity = compactEntity(expandedEntity, NGSILD_TEST_CORE_CONTEXTS)

        assertJsonPayloadsAreEqual(
            serializeObject(deserializedPayload.plus(JSONLD_CONTEXT_KW to NGSILD_TEST_CORE_CONTEXT)),
            serializeObject(compactedEntity)
        )
    }

    @Test
    fun `compactAttribute should restore GeoProperty sub-attributes to GeoJSON`() = runTest {
        val attributePayload = mapOf(
            "type" to "Property",
            "value" to 12,
            "origin" to mapOf(
                "type" to "GeoProperty",
                "value" to mapOf("type" to "Point", "coordinates" to listOf(1, 2))
            )
        )
        val expandedAttribute = expandAttribute("temperature", attributePayload, NGSILD_TEST_CORE_CONTEXTS)

        val compactedAttribute = compactAttribute(mapOf(expandedAttribute), NGSILD_TEST_CORE_CONTEXTS)

        assertJsonPayloadsAreEqual(
            serializeObject(mapOf("temperature" to attributePayload)),
            serializeObject(compactedAttribute)
        )
    }

    @Test
    fun `expandJsonLdEntitySafe should return a BadRequestData error when a GeoProperty value is not GeoJSON`() =
        runTest {
            val payload = mapOf(
                "id" to "urn:ngsi-ld:Device:01234",
                "type" to "Device",
                "temperature" to mapOf(
                    "type" to "Property",
                    "value" to 12,
                    "origin" to mapOf("type" to "GeoProperty", "value" to "POINT (1 2)")
                )
            )

            expandJsonLdEntitySafe(payload, NGSILD_TEST_CORE_CONTEXTS).shouldFail {
                assertInstanceOf(BadRequestDataException::class.java, it)
                assertEquals(
                    "The value of a GeoProperty must be a GeoJSON geometry object, got: POINT (1 2)",
                    it.message
                )
            }
        }

    @Test
    fun `expandJsonLdEntitySafe should not transform a GeoProperty-like content inside a JsonProperty`() = runTest {
        val payload =
            """
            {
                "id": "urn:ngsi-ld:Device:01234",
                "type": "Device",
                "config": {
                    "type": "JsonProperty",
                    "json": {
                        "type": "GeoProperty",
                        "value": { "type": "Point", "coordinates": [ 1, 2 ] }
                    }
                }
            }
            """.trimIndent()

        val expandedEntity = expandJsonLdEntitySafe(payload.deserializeAsMap(), NGSILD_TEST_CORE_CONTEXTS)
            .shouldSucceedAndResult()

        assertThat(serializeObject(expandedEntity.members)).doesNotContain("POINT")
    }

    private fun ExpandedAttributeInstance.getSubAttribute(name: String): ExpandedAttributeInstance =
        this[NGSILD_DEFAULT_VOCAB + name]!!.first() as ExpandedAttributeInstance

    private fun ExpandedAttributeInstance.getSubAttributeValue(name: String): String? =
        getSubAttribute(name).getMemberValueAsString(NGSILD_PROPERTY_VALUE)

    @Test
    fun `compactTerm should correctly compact a term when it is in the provided contexts`() = runTest {
        assertEquals(
            INCOMING_TERM,
            compactTerm(INCOMING_IRI, APIC_COMPOUND_CONTEXTS)
        )
    }

    @Test
    fun `compactTerm should return the input term when it cannot compact it`() = runTest {
        assertEquals(
            INCOMING_IRI,
            compactTerm(INCOMING_IRI, NGSILD_TEST_CORE_CONTEXTS)
        )
    }

    @Test
    fun `compactAttribute should correctly compact a Property attribute`() = runTest {
        val expandedProperty = mapOf(
            INCOMING_IRI to listOf(
                mapOf(
                    JSONLD_TYPE_KW to listOf(NGSILD_PREFIX + "Property"),
                    NGSILD_PROPERTY_VALUE to listOf(
                        mapOf(JSONLD_VALUE_KW to "propertyValue")
                    )
                )
            )
        )

        val compactedProperty = compactAttribute(expandedProperty, APIC_COMPOUND_CONTEXTS)

        assertThat(compactedProperty).containsExactlyEntriesOf(
            mapOf(
                INCOMING_TERM to mapOf(
                    "type" to "Property",
                    "value" to "propertyValue"
                )
            )
        )
    }

    @Test
    fun `compactAttribute should correctly compact a JsonProperty attribute`() = runTest {
        val expandedAttribute = mapOf(
            LUMINOSITY_IRI to listOf(
                mapOf(
                    JSONLD_TYPE_KW to listOf(NGSILD_PREFIX + "JsonProperty"),
                    NGSILD_JSONPROPERTY_JSON to listOf(
                        mapOf(
                            JSONLD_TYPE_KW to JSONLD_JSON_KW,
                            JSONLD_VALUE_KW to mapOf(
                                "nestedKey" to "nestedValue",
                                "isActive" to true,
                                "count" to 42
                            )
                        )
                    )
                )
            )
        )

        val compactedAttribute = compactAttribute(expandedAttribute, APIC_COMPOUND_CONTEXTS)

        assertThat(compactedAttribute).containsExactlyEntriesOf(
            mapOf(
                LUMINOSITY_TERM to mapOf(
                    "type" to "JsonProperty",
                    "json" to mapOf(
                        "nestedKey" to "nestedValue",
                        "isActive" to true,
                        "count" to 42
                    )
                )
            )
        )
    }

    @Test
    fun `deleteAndReload should return a ResourceNotFound exception when a context is not in the cache`() = runTest {
        val contextUrl = "http://other.stellio.test/jsonld-contexts/never-encountered-context.jsonld"
        deleteAndReload(contextUrl.toUri(), false).shouldFail {
            assertInstanceOf(ResourceNotFoundException::class.java, it)
            assertEquals(
                "Context with id $contextUrl was not found in the cache",
                it.message
            )
        }
    }

    @Test
    fun `it should limit the number of cached active contexts`() = runTest {
        val capacity = JsonLdProcessor.ACTIVE_CONTEXT_CACHE_CAPACITY
        repeat(capacity) {
            val contexts = List(it / 2 + 1) { NGSILD_TEST_CORE_CONTEXT }
            expandJsonLdTerm("incoming", if (it % 2 == 0) contexts else listOf(APIC_CONTEXT) + contexts)
        }
        expandJsonLdTerm("incoming", APIC_COMPOUND_CONTEXTS)

        assertThat(JsonLdProcessor.activeContextCache).hasSizeBetween(1, capacity)
    }

    @Test
    fun `deleteAndReload should delete and reload a context from the cache`() = runTest {
        val contextUrl = "http://other.stellio.test/jsonld-contexts/ngsi-ld-core-context-v1.9.jsonld"

        // expand a term to populate the cache
        expandJsonLdTerm(INCOMING_TERM, listOf(contextUrl))

        jsonLdContextServerExtension.checkGetOnUrlPath("/jsonld-contexts/ngsi-ld-core-context-v1.9.jsonld")
        jsonLdContextServerExtension.resetAllRequests()

        deleteAndReload(contextUrl.toUri(), true).shouldSucceed()

        jsonLdContextServerExtension.checkGetOnUrlPath("/jsonld-contexts/ngsi-ld-core-context-v1.9.jsonld")
    }

    @Test
    fun `deleteAndReload should delete a context from the cache and use the refreshed one`() = runTest {
        val contextUrl = "http://other.stellio.test/jsonld-contexts/apic.jsonld"

        assertEquals(
            INCOMING_IRI,
            expandJsonLdTerm(INCOMING_TERM, listOf(contextUrl))
        )

        deleteAndReload(contextUrl.toUri(), false).shouldSucceed()

        val otherNamespaceContextUrl = "http://other.stellio.test/jsonld-contexts/apic-other-namespace.jsonld"
        assertEquals(
            "https://vocab.egm.io/incoming",
            expandJsonLdTerm(INCOMING_TERM, listOf(otherNamespaceContextUrl))
        )
    }

    @Test
    fun `deleteAndReload should invalidate the cached active contexts built from the deleted context`() = runTest {
        val contextName = "reloadable-context.jsonld"
        val contextUrl = "http://other.stellio.test/jsonld-contexts/$contextName"
        val newIncomingIri = "https://vocab.egm.io/incoming"
        fun contextContent(incomingIri: String) = """{ "@context": { "$INCOMING_TERM": "$incomingIri" } }"""

        jsonLdContextServerExtension.stubContext(contextName, contextContent(INCOMING_IRI))
        assertEquals(INCOMING_IRI, expandJsonLdTerm(INCOMING_TERM, listOf(contextUrl)))

        // the context changes at its source: the cached version is still used until it is deleted
        jsonLdContextServerExtension.stubContext(contextName, contextContent(newIncomingIri))
        assertEquals(INCOMING_IRI, expandJsonLdTerm(INCOMING_TERM, listOf(contextUrl)))

        deleteAndReload(contextUrl.toUri(), false).shouldSucceed()

        assertEquals(newIncomingIri, expandJsonLdTerm(INCOMING_TERM, listOf(contextUrl)))
    }

    companion object {
        // Create a specific instance of the JSON-LD context server extension to be able to call check methods on it
        @JvmStatic
        @RegisterExtension
        private val jsonLdContextServerExtension = JsonLdContextServerExtension("other.stellio.test")
    }

    @Test
    fun `expandJsonLdTermWithCache should expand a term and keep it in the cache`() {
        val cache = mutableMapOf<String, ExpandedTerm>()

        assertEquals(INCOMING_IRI, expandJsonLdTermWithCache(INCOMING_TERM, APIC_COMPOUND_CONTEXTS, cache))
        assertEquals(mapOf(INCOMING_TERM to INCOMING_IRI), cache)
    }

    @Test
    fun `expandJsonLdTermWithCache should return the cached value of an already expanded term`() {
        val cache = mutableMapOf(INCOMING_TERM to "https://vocab.egm.io/cached")

        assertEquals(
            "https://vocab.egm.io/cached",
            expandJsonLdTermWithCache(INCOMING_TERM, APIC_COMPOUND_CONTEXTS, cache)
        )
    }
}
