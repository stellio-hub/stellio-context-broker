package com.egm.stellio.shared.model

import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.assertJsonPayloadsAreEqual
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import java.util.stream.Stream

class LanguageFilterTests {

    companion object {

        @JvmStatic
        fun normalizedResultsProvider(): Stream<Arguments> {
            return Stream.of(
                Arguments.of(
                    "nl",
                    """
                    "languageProperty": {
                        "type": "Property",
                        "value": "Grote Markt",
                        "lang": "nl"
                    }
                    """.trimIndent()
                ),
                Arguments.of(
                    "en",
                    """
                    "languageProperty": {
                        "type": "Property",
                        "value": "Big Place",
                        "lang": "@none"
                    }
                    """.trimIndent()
                ),
                Arguments.of(
                    "*",
                    """
                    "languageProperty": {
                        "type": "Property",
                        "value": "Big Place",
                        "lang": "@none"
                    }
                    """.trimIndent()
                ),
                Arguments.of(
                    "fr-CH,fr;q=0.9,en;q=0.8,*;q=0.5",
                    """
                    "languageProperty": {
                        "type": "Property",
                        "value": "Grand Place",
                        "lang": "fr"
                    }
                    """.trimIndent()
                )
            )
        }

        @JvmStatic
        fun simplifiedResultsProvider(): Stream<Arguments> {
            return Stream.of(
                Arguments.of(
                    "nl",
                    """
                    "languageProperty": "Grote Markt"
                    """.trimIndent()
                ),
                Arguments.of(
                    "en",
                    """
                    "languageProperty": "Grand Place"
                    """.trimIndent()
                ),
                Arguments.of(
                    "*",
                    """
                    "languageProperty": "Grand Place"
                    """.trimIndent()
                ),
                Arguments.of(
                    "fr-CH,fr;q=0.9,en;q=0.8,*;q=0.5",
                    """
                    "languageProperty": "Grand Place"
                    """.trimIndent()
                )
            )
        }
    }

    @ParameterizedTest
    @MethodSource("com.egm.stellio.shared.model.LanguageFilterTests#normalizedResultsProvider")
    fun `toFilteredLanguageProperties should return the normalized representation for a language filter`(
        languageFilter: String,
        expectedAttribute: String
    ) {
        val compactedEntity = """
            {
                "id": "urn:ngsi-ld:Entity:01",
                "type": "Entity",
                "languageProperty": {
                    "type": "LanguageProperty",
                    "languageMap": {
                        "fr": "Grand Place",
                        "nl": "Grote Markt",
                        "@none": "Big Place"
                    }
                }
            }
        """.trimIndent()
            .deserializeAsMap()

        val filteredRepresentation = compactedEntity.toFilteredLanguageProperties(languageFilter)

        val expectedFilteredRepresentation = """
            {
               "id": "urn:ngsi-ld:Entity:01",
               "type": "Entity",
               $expectedAttribute
            }
        """.trimIndent()

        assertJsonPayloadsAreEqual(expectedFilteredRepresentation, serializeObject(filteredRepresentation))
    }

    @ParameterizedTest
    @MethodSource("com.egm.stellio.shared.model.LanguageFilterTests#simplifiedResultsProvider")
    fun `toFinalRepresentation should return the simplified representation for a language filter`(
        languageFilter: String,
        expectedAttribute: String
    ) {
        val compactedEntity = """
            {
                "id": "urn:ngsi-ld:Entity:01",
                "type": "Entity",
                "languageProperty": {
                    "type": "LanguageProperty",
                    "languageMap": {
                        "fr": "Grand Place",
                        "nl": "Grote Markt"
                    }
                }
            }
        """.trimIndent()
            .deserializeAsMap()

        val filteredRepresentation = compactedEntity.toFinalRepresentation(
            NgsiLdDataRepresentation(
                EntityRepresentation.JSON,
                AttributeRepresentation.SIMPLIFIED,
                false,
                languageFilter
            )
        )

        val expectedFilteredRepresentation = """
            {
               "id": "urn:ngsi-ld:Entity:01",
               "type": "Entity",
               $expectedAttribute
            }
        """.trimIndent()

        assertJsonPayloadsAreEqual(expectedFilteredRepresentation, serializeObject(filteredRepresentation))
    }

    @Test
    fun `toFilteredLanguageProperties should filter language properties for sub attributes`() = runTest {
        val entity = """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "managedBy": {
                    "type": "Relationship",
                    "object": "urn:ngsi-ld:Beekeeper:1",
                    "name": {
                        "type": "LanguageProperty",
                        "languageMap": {
                            "en": "beekeeper",
                            "fr": "apiculteur"
                        }
                    }
                }
            }
        """.trimIndent().deserializeAsMap()

        val filteredEntity = entity.toFilteredLanguageProperties("en")

        assertJsonPayloadsAreEqual(
            """
                {
                    "id": "urn:ngsi-ld:Beehive:01",
                    "type": "Beehive",
                    "managedBy": {
                        "type": "Relationship",
                        "object": "urn:ngsi-ld:Beekeeper:1",
                        "name": {
                            "type": "Property",
                            "value": "beekeeper",
                            "lang": "en"
                        }
                    }
                }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    @Test
    fun `toFilteredLanguageProperties should filter an attribute and its sub attributes`() = runTest {
        val entity = """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "LanguageProperty",
                    "languageMap": {
                        "en": "beekeeper",
                        "fr": "apiculteur"
                    },
                    "subAttribute": {
                        "type": "LanguageProperty",
                        "languageMap": {
                            "en": "English",
                            "fr": "Français"
                        }
                    }
                }
            }
        """.trimIndent().deserializeAsMap()

        val filteredEntity = entity.toFilteredLanguageProperties("en")

        assertJsonPayloadsAreEqual(
            """
             {
                 "id": "urn:ngsi-ld:Beehive:01",
                 "type": "Beehive",
                 "name": {
                     "type": "Property",
                     "value": "beekeeper",
                     "lang": "en",
                     "subAttribute": {
                         "type": "Property",
                         "value": "English",
                         "lang": "en"
                     }
                 }
             }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    @Test
    fun `toFilteredLanguageProperties should filter language properties with other core members`() = runTest {
        val entity = """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "LanguageProperty",
                    "languageMap": {
                        "en": "beekeeper",
                        "fr": "apiculteur"
                    },
                    "observedAt": "2024-11-30T00:00:00Z"
                }
            }
        """.trimIndent().deserializeAsMap()

        val filteredEntity = entity.toFilteredLanguageProperties("en")

        assertJsonPayloadsAreEqual(
            """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "Property",
                    "value": "beekeeper",
                    "lang": "en",
                    "observedAt": "2024-11-30T00:00:00Z"
                }
            }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    @Test
    fun `toFilteredLanguageProperties should keep the instanceId of temporal instances`() = runTest {
        val entity = """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": [
                    {
                        "type": "LanguageProperty",
                        "languageMap": { "en": "beekeeper", "fr": "apiculteur" },
                        "instanceId": "urn:ngsi-ld:Instance:01",
                        "observedAt": "2024-11-30T00:00:00Z"
                    }
                ],
                "temperature": [
                    {
                        "type": "Property",
                        "value": 22,
                        "instanceId": "urn:ngsi-ld:Instance:02",
                        "observedAt": "2024-11-30T00:00:00Z"
                    }
                ]
            }
        """.trimIndent().deserializeAsMap()

        val filteredEntity = entity.toFilteredLanguageProperties("fr")

        assertJsonPayloadsAreEqual(
            """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": [
                    {
                        "type": "Property",
                        "value": "apiculteur",
                        "lang": "fr",
                        "instanceId": "urn:ngsi-ld:Instance:01",
                        "observedAt": "2024-11-30T00:00:00Z"
                    }
                ],
                "temperature": [
                    {
                        "type": "Property",
                        "value": 22,
                        "instanceId": "urn:ngsi-ld:Instance:02",
                        "observedAt": "2024-11-30T00:00:00Z"
                    }
                ]
            }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    @Test
    fun `toFilteredLanguageProperties should return the values of a Property for a temporalValues representation`() =
        runTest {
            val filteredEntity = buildTemporalValuesEntity(
                """{ "en": "beekeeper", "fr": "apiculteur" }""",
                """{ "en": "beekeepers", "fr": "apiculteurs" }"""
            ).toFilteredLanguageProperties("fr")

            assertJsonPayloadsAreEqual(
                """
                {
                    "id": "urn:ngsi-ld:Beehive:01",
                    "type": "Beehive",
                    "name": {
                        "type": "Property",
                        "values": [
                            [ "apiculteur", "2024-11-30T00:00:00Z" ],
                            [ "apiculteurs", "2024-12-01T00:00:00Z" ]
                        ],
                        "lang": "fr"
                    }
                }
                """.trimIndent(),
                serializeObject(filteredEntity)
            )
        }

    @Test
    fun `toFilteredLanguageProperties should not give a lang for temporal values in different languages`() = runTest {
        val filteredEntity = buildTemporalValuesEntity(
            """{ "en": "beekeeper", "fr": "apiculteur" }""",
            """{ "en": "beekeepers" }"""
        ).toFilteredLanguageProperties("fr")

        assertJsonPayloadsAreEqual(
            """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "Property",
                    "values": [
                        [ "apiculteur", "2024-11-30T00:00:00Z" ],
                        [ "beekeepers", "2024-12-01T00:00:00Z" ]
                    ]
                }
            }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    @Test
    fun `toFilteredLanguageProperties should keep an aggregated language property as it is`() = runTest {
        val entity = """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "LanguageProperty",
                    "totalCount": [ [ 2, "2024-01-01T00:00:00Z", "2025-01-01T00:00:00Z" ] ]
                }
            }
        """.trimIndent()

        val filteredEntity = entity.deserializeAsMap().toFilteredLanguageProperties("fr")

        assertJsonPayloadsAreEqual(entity, serializeObject(filteredEntity))
    }

    @Test
    fun `toFilteredLanguageProperties should keep the valueType of a filtered language property`() = runTest {
        val entity = """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "LanguageProperty",
                    "languageMap": {
                        "en": "beekeeper",
                        "fr": "apiculteur"
                    },
                    "valueType": "langString"
                }
            }
        """.trimIndent().deserializeAsMap()

        val filteredEntity = entity.toFilteredLanguageProperties("en")

        assertJsonPayloadsAreEqual(
            """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "Property",
                    "value": "beekeeper",
                    "valueType": "langString",
                    "lang": "en"
                }
            }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    @Test
    fun `toFilteredLanguageProperties should keep the datasetId of temporal values`() = runTest {
        val filteredEntity = """
        {
            "id": "urn:ngsi-ld:Beehive:01",
            "type": "Beehive",
            "name": [
                {
                    "type": "LanguageProperty",
                    "languageMaps": [ [ { "languageMap": { "en": "beekeeper" } }, "2024-11-30T00:00:00Z" ] ]
                },
                {
                    "type": "LanguageProperty",
                    "datasetId": "urn:ngsi-ld:Dataset:fr",
                    "languageMaps": [ [ { "languageMap": { "fr": "apiculteur" } }, "2024-11-30T00:00:00Z" ] ]
                }
            ]
        }
        """.trimIndent().deserializeAsMap().toFilteredLanguageProperties("fr")

        assertJsonPayloadsAreEqual(
            """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": [
                    {
                        "type": "Property",
                        "values": [ [ "beekeeper", "2024-11-30T00:00:00Z" ] ],
                        "lang": "en"
                    },
                    {
                        "type": "Property",
                        "datasetId": "urn:ngsi-ld:Dataset:fr",
                        "values": [ [ "apiculteur", "2024-11-30T00:00:00Z" ] ],
                        "lang": "fr"
                    }
                ]
            }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    @Test
    fun `toFilteredLanguageProperties should keep the datasetId of a normalized language property`() = runTest {
        val filteredEntity = """
        {
            "id": "urn:ngsi-ld:Beehive:01",
            "type": "Beehive",
            "name": {
                "type": "LanguageProperty",
                "datasetId": "urn:ngsi-ld:Dataset:01",
                "languageMap": { "en": "beekeeper", "fr": "apiculteur" }
            }
        }
        """.trimIndent().deserializeAsMap().toFilteredLanguageProperties("fr")

        assertJsonPayloadsAreEqual(
            """
            {
                "id": "urn:ngsi-ld:Beehive:01",
                "type": "Beehive",
                "name": {
                    "type": "Property",
                    "datasetId": "urn:ngsi-ld:Dataset:01",
                    "value": "apiculteur",
                    "lang": "fr"
                }
            }
            """.trimIndent(),
            serializeObject(filteredEntity)
        )
    }

    private fun buildTemporalValuesEntity(firstLanguageMap: String, secondLanguageMap: String): CompactedEntity =
        """
        {
            "id": "urn:ngsi-ld:Beehive:01",
            "type": "Beehive",
            "name": {
                "type": "LanguageProperty",
                "languageMaps": [
                    [ { "languageMap": $firstLanguageMap }, "2024-11-30T00:00:00Z" ],
                    [ { "languageMap": $secondLanguageMap }, "2024-12-01T00:00:00Z" ]
                ]
            }
        }
        """.trimIndent().deserializeAsMap()
}
