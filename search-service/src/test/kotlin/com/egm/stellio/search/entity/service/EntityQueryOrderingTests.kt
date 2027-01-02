package com.egm.stellio.search.entity.service

import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.common.model.Collation
import com.egm.stellio.search.common.model.OrderingParams
import com.egm.stellio.search.common.util.allToMappedList
import com.egm.stellio.search.common.util.execute
import com.egm.stellio.search.entity.model.Attribute
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.search.support.WithKafkaContainer
import com.egm.stellio.search.support.WithTimescaleContainer
import com.egm.stellio.search.temporal.service.AttributeInstanceService
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.queryparameter.PaginationQuery
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXT
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.unavailableCollationMessage
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.sampleDataToNgsiLdEntity
import com.egm.stellio.shared.util.shouldFailWith
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.ninjasquad.springmockk.MockkBean
import io.mockk.coEvery
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.MethodSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate
import org.springframework.data.r2dbc.core.delete
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.ActiveProfiles
import java.util.stream.Stream

@SpringBootTest
@ActiveProfiles("test")
class EntityQueryOrderingTests : WithTimescaleContainer, WithKafkaContainer() {

    @Autowired
    private lateinit var entityQueryService: EntityQueryService

    @Autowired
    private lateinit var entityService: EntityService

    @Autowired
    private lateinit var databaseClient: DatabaseClient

    @Autowired
    private lateinit var r2dbcEntityTemplate: R2dbcEntityTemplate

    @MockkBean
    private lateinit var authorizationService: AuthorizationService

    @MockkBean(relaxed = true)
    private lateinit var attributeInstanceService: AttributeInstanceService

    @BeforeEach
    fun installCollations() = runBlocking {
        listOf("und-u-kn", "und-u-kf-upper", "und-u-ks-level2", "de-u-co-phonebk").forEach {
            databaseClient.sql(
                """
                CREATE COLLATION IF NOT EXISTS "$it-x-icu" (provider = icu, locale = '$it', deterministic = false)
                """.trimIndent()
            ).execute().shouldSucceed()
        }
    }

    @AfterEach
    fun deleteEntities() {
        r2dbcEntityTemplate.delete<Entity>().from("entity_payload").all().block()
        r2dbcEntityTemplate.delete<Attribute>().from("temporal_entity_attribute").all().block()
    }

    @ParameterizedTest
    @CsvSource(
        "id;asc,'Apiary:05,BeeHive:01,BeeHive:02,Beekeeper:04,MultiTypes:03'",
        "id;desc,'MultiTypes:03,Beekeeper:04,BeeHive:02,BeeHive:01,Apiary:05'",
        "createdAt,'BeeHive:01,BeeHive:02,MultiTypes:03,Beekeeper:04,Apiary:05'",
        "name;desc,'BeeHive:01'",
        "string,'BeeHive:01,BeeHive:02'",
        "relationship,'BeeHive:01,BeeHive:02'",
        "multiValuedRelationship,'BeeHive:01,BeeHive:02'",
        "string.createdAt,'BeeHive:01,BeeHive:02'",
        "integer;desc,'BeeHive:01,BeeHive:02'",
        "float;desc,'BeeHive:02,BeeHive:01'",
        "observedProperty.observedAt,'BeeHive:01,BeeHive:02'",
        "jsonObject[aNumber];desc,'BeeHive:02,BeeHive:01'",
        "jsonObject[aString];desc,'BeeHive:01,BeeHive:02'",
        "jsonObject[anObject.name];desc,'BeeHive:02,BeeHive:01'",
        "jsonObject[anObject.name];asc,'BeeHive:01,BeeHive:02'",
        "propertyWithMetadata.license;desc,'BeeHive:02,BeeHive:01'",
        "'type,id;desc','Apiary:05,BeeHive:02,BeeHive:01,Beekeeper:04,MultiTypes:03'",
        "'relationship;desc,name','BeeHive:02,BeeHive:01'",
    )
    fun `queryEntities should apply order by`(orderBy: String, expectedOrder: String) = runTest {
        listOf(
            "entity_with_all_attributes_1.jsonld",
            "entity_with_all_attributes_2.jsonld",
            "entity_with_multi_types.jsonld",
            "beekeeper.jsonld",
            "apiary.jsonld"
        ).forEach { createRawEntity(loadSampleData(it)) }

        val expectedIds = expectedOrder.split(',').map { "urn:ngsi-ld:$it" }
        assertEquals(expectedIds, queryIds(orderBy, null).take(expectedIds.size))
    }

    @ParameterizedTest
    @CsvSource(
        // ICU root order by default
        "name, , 'apple,ärter,åsna,Banana,cherry,item10,Item2,item9,muffin,Müller,Mzz,Zebra'",
        "name;desc, , 'Zebra,Mzz,Müller,muffin,item9,Item2,item10,cherry,Banana,åsna,ärter,apple'",
        "name, sv, 'apple,Banana,cherry,item10,Item2,item9,muffin,Müller,Mzz,Zebra,åsna,ärter'",
        "name, und-u-kn, 'apple,ärter,åsna,Banana,cherry,Item2,item9,item10,muffin,Müller,Mzz,Zebra'",
        "name, de-u-co-phonebk, 'ärter,apple,åsna,Banana,cherry,item10,Item2,item9,Müller,muffin,Mzz,Zebra'"
    )
    fun `queryEntities should order strings according to the collation`(
        orderBy: String,
        collation: String?,
        expectedOrder: String
    ) = runTest {
        val names =
            listOf("Banana", "åsna", "apple", "cherry", "Zebra", "ärter", "item9", "Item2", "item10", "muffin", "Mzz")
                .plus("Müller")
        names.forEachIndexed { index, name -> createEntity("urn:ngsi-ld:BeeHive:$index", mapOf("name" to name)) }

        val orderedNames = queryIds(orderBy, collation).map { names[it.substringAfterLast(':').toInt()] }
        assertEquals(expectedOrder.split(','), orderedNames)
    }

    @ParameterizedTest
    @CsvSource(
        ", 'item10,item2,Item2,item9'",
        "und-u-kn, 'item2,Item2,item9,item10'",
        "und-u-kf-upper, 'item10,Item2,item2,item9'"
    )
    fun `queryEntities should order ids according to the collation`(
        collation: String?,
        expectedOrder: String
    ) = runTest {
        listOf("Item2", "item9", "item10", "item2").forEach { createEntity("urn:ngsi-ld:BeeHive:$it") }

        assertEquals(
            expectedOrder.split(',').map { "urn:ngsi-ld:BeeHive:$it" },
            queryIds("id", collation)
        )
    }

    @Test
    fun `queryEntities should use the next member when two strings are equal for the collation`() = runTest {
        createEntity("urn:ngsi-ld:BeeHive:1", mapOf("name" to "bob", "humidity" to 2))
        createEntity("urn:ngsi-ld:BeeHive:2", mapOf("name" to "Bob", "humidity" to 1))
        createEntity("urn:ngsi-ld:BeeHive:3", mapOf("name" to "BOB", "humidity" to 3))

        assertEquals(
            listOf("urn:ngsi-ld:BeeHive:2", "urn:ngsi-ld:BeeHive:1", "urn:ngsi-ld:BeeHive:3"),
            queryIds("name,humidity", "und-u-ks-level2")
        )
    }

    @ParameterizedTest
    @CsvSource("name", "name;desc")
    fun `queryEntities should put the entities without the attribute last`(orderBy: String) = runTest {
        createEntity("urn:ngsi-ld:BeeHive:1")
        createEntity("urn:ngsi-ld:BeeHive:2", mapOf("name" to "name"))
        createEntity("urn:ngsi-ld:BeeHive:3", mapOf("name" to 12))

        assertEquals("urn:ngsi-ld:BeeHive:1", queryIds(orderBy, null).last())
    }

    @Test
    fun `queryEntities should give consistent pages when the entities have the same value`() = runTest {
        val ids = (1..9).map { "urn:ngsi-ld:BeeHive:$it" }
        ids.shuffled().forEach { createEntity(it, mapOf("name" to "same")) }

        assertEquals(ids, ids.indices.flatMap { queryIds("name", null, PaginationQuery(offset = it, limit = 1)) })
    }

    private val valueOfEachDatatype = mapOf(
        "number" to """{ "type": "Property", "value": 12 }""",
        "string" to """{ "type": "Property", "value": "12" }""",
        "object" to """{ "type": "Property", "value": { "member": 12 } }""",
        "array" to """{ "type": "Property", "value": [12, 13] }""",
        "boolean" to """{ "type": "Property", "value": true }""",
        "time" to """{ "type": "Property", "value": { "@type": "Time", "@value": "12:00:00" } }""",
        "date" to """{ "type": "Property", "value": { "@type": "Date", "@value": "2026-01-01" } }""",
        "datetime" to
            """{ "type": "Property", "value": { "@type": "DateTime", "@value": "2026-01-01T12:00:00Z" } }"""
    )

    @Test
    fun `queryEntities should apply the datatype comparison order`() = runTest {
        val datatypes = valueOfEachDatatype.keys.toList()
        datatypes.reversed().forEach { createEntityWithAttribute(it, valueOfEachDatatype.getValue(it)) }
        createEntity("urn:ngsi-ld:BeeHive:missing")

        assertOrder(datatypes + "missing", "attribute")
        assertOrder(datatypes.reversed() + "missing", "attribute;desc")
    }

    @ParameterizedTest
    @CsvSource("'1,2,null,missing',asc", "'2,1,null,missing',desc")
    fun `queryEntities should put the null values then the missing ones last`(
        expectedOrder: String,
        direction: String
    ) = runTest {
        createEntity("urn:ngsi-ld:BeeHive:missing")
        listOf("null" to "null", "2" to "\"b\"", "1" to "1").forEach { (id, value) ->
            createEntityWithAttribute(
                id,
                """{ "type": "JsonProperty", "json": { "member": $value, "other": 1 } }"""
            )
        }

        assertOrder(expectedOrder.split(','), "attribute[member];$direction", jsonKeys = setOf("attribute"))
    }

    @ParameterizedTest
    @MethodSource("propertyValuesProvider", "attributeTypesProvider")
    fun `queryEntities should order the values of`(
        @Suppress("unused") description: String,
        orderBy: String,
        jsonKeys: Set<String>,
        langProperties: Set<String>,
        orderedValues: List<String>
    ) = runTest {
        // created in reverse order, for the last key (the id) to not give the expected order
        val ids = orderedValues.indices.map { "${9 - it}" }
        ids.zip(orderedValues).forEach { (id, value) -> createEntityWithAttribute(id, value) }

        assertOrder(ids, orderBy, jsonKeys, langProperties)
        assertOrder(ids.reversed(), "$orderBy;desc", jsonKeys, langProperties)
    }

    @Test
    fun `checkCollation should accept all the ICU collations provided by PostgreSQL`() = runTest {
        val names = databaseClient.sql("SELECT collname FROM pg_collation WHERE collname LIKE '%-x-icu'")
            .allToMappedList { it["collname"] as String }

        assertTrue(names.size > 800)
        names.forEach {
            val collation = Collation.parse(it.removeSuffix("-x-icu")).shouldSucceedAndResult()
            assertEquals(it, collation.sqlName)
        }
        entityQueryService.checkCollation(Collation.parse("SV-se").shouldSucceedAndResult()).shouldSucceed()
    }

    @Test
    fun `queryEntities should fail if the collation is not available in the database`() = runTest {
        val ordering = OrderingParams.fromUnparsedParams(null, "und-u-ks-level1", APIC_COMPOUND_CONTEXTS)
            .shouldSucceedAndResult()

        entityQueryService.queryEntities(
            EntitiesQueryFromGet(
                ordering = ordering,
                paginationQuery = PaginationQuery(offset = 0, limit = 30),
                contexts = APIC_COMPOUND_CONTEXTS
            )
        ).shouldFailWith {
            it is BadRequestDataException && it.message == unavailableCollationMessage("und-u-ks-level1")
        }
    }

    private suspend fun createEntity(id: String, attributes: Map<String, Any> = emptyMap()) {
        val rawEntity = mapOf("id" to id, "type" to "BeeHive", "@context" to listOf(APIC_COMPOUND_CONTEXT)) +
            attributes.mapValues { mapOf("type" to "Property", "value" to it.value) }
        createRawEntity(serializeObject(rawEntity))
    }

    private suspend fun createEntityWithAttribute(id: String, attribute: String) =
        createRawEntity(
            """
            {
                "id": "urn:ngsi-ld:BeeHive:$id",
                "type": "BeeHive",
                "attribute": $attribute,
                "@context": ["$APIC_COMPOUND_CONTEXT"]
            }
            """.trimIndent()
        )

    private suspend fun assertOrder(
        expectedIds: List<String>,
        orderBy: String,
        jsonKeys: Set<String> = emptySet(),
        langProperties: Set<String> = emptySet()
    ) = assertEquals(
        expectedIds,
        queryIds(orderBy, null, jsonKeys = jsonKeys, langProperties = langProperties).map { it.substringAfterLast(':') }
    )

    private suspend fun createRawEntity(rawEntity: String) {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()
        coEvery { attributeInstanceService.create(any()) } returns Unit.right()

        val (expandedEntity, ngsiLdEntity) = rawEntity.sampleDataToNgsiLdEntity().shouldSucceedAndResult()
        entityService.createEntity(ngsiLdEntity, expandedEntity).shouldSucceed()
    }

    private suspend fun queryIds(
        orderBy: String,
        collation: String?,
        paginationQuery: PaginationQuery = PaginationQuery(offset = 0, limit = 30),
        jsonKeys: Set<String> = emptySet(),
        langProperties: Set<String> = emptySet()
    ): List<String> {
        val ordering = OrderingParams.fromUnparsedParams(
            orderBy.split(','),
            collation,
            APIC_COMPOUND_CONTEXTS,
            jsonKeys,
            langProperties
        ).shouldSucceedAndResult()
        return entityQueryService.queryEntities(
            EntitiesQueryFromGet(
                ordering = ordering,
                paginationQuery = paginationQuery,
                contexts = APIC_COMPOUND_CONTEXTS
            ),
            null
        ).map { it.toString() }
    }

    companion object {

        private val onAttribute = setOf("attribute")

        private fun arguments(
            description: String,
            orderedValues: List<String>,
            orderBy: String = "attribute",
            jsonKeys: Set<String> = emptySet(),
            langProperties: Set<String> = emptySet()
        ): Arguments = Arguments.of(description, orderBy, jsonKeys, langProperties, orderedValues)

        private fun properties(vararg values: String) = values.map { """{ "type": "Property", "value": $it }""" }

        @JvmStatic
        fun propertyValuesProvider(): Stream<Arguments> = Stream.of(
            arguments("numbers", properties("-1", "2", "10.5", "11")),
            arguments("booleans", properties("false", "true")),
            arguments("objects", properties("""{ "a": 2 }""", """{ "a": 10 }""")),
            arguments("arrays, comparing the size first then the items", properties("[1, 5]", "[3, 1]", "[1, 5, 0]")),
            arguments(
                "datetimes, comparing the instants",
                properties(
                    """{ "@type": "DateTime", "@value": "2026-01-01T12:00:00+02:00" }""",
                    """{ "@type": "DateTime", "@value": "2026-01-01T11:00:00Z" }""",
                    """{ "@type": "DateTime", "@value": "2026-01-01T11:00:00.5Z" }"""
                )
            ),
            arguments(
                "a member of a Property",
                properties("""{ "a": { "b": 2 } }""", """{ "a": { "b": "text" } }"""),
                "attribute[a.b]"
            ),
            arguments(
                "a sub-attribute",
                listOf("2", "10", "\"text\"").map {
                    """
                    { "type": "Property", "value": 1, "sub": { "type": "Property", "value": $it } }
                    """.trimIndent()
                },
                "attribute.sub"
            ),
            arguments(
                "a Property with several instances, comparing the first ones",
                listOf("1" to "10", "2" to "0", "\"a\"" to "1", "\"b\"" to "0").map { (first, second) ->
                    """
                    [
                        { "type": "Property", "value": $first },
                        { "type": "Property", "value": $second, "datasetId": "urn:ngsi-ld:Dataset:1" }
                    ]
                    """.trimIndent()
                }
            )
        )

        @JvmStatic
        fun attributeTypesProvider(): Stream<Arguments> = Stream.of(
            arguments(
                "a Relationship, arrays after single objects",
                listOf("\"urn:a:1\"", "\"urn:a:2\"", """["urn:a:1", "urn:a:2"]""")
                    .map { """{ "type": "Relationship", "object": $it }""" }
            ),
            arguments(
                "a VocabProperty",
                listOf("apple", "Banana", "cherry").map { """{ "type": "VocabProperty", "vocab": "$it" }""" }
            ),
            arguments(
                "a GeoProperty, as an object",
                properties("1", "\"text\"") +
                    """{ "type": "GeoProperty", "value": { "type": "Point", "coordinates": [1.0, 2.0] } }""" +
                    properties("[1, 2]")
            ),
            arguments(
                "a ListProperty, as an array even with a single item",
                properties("\"text\"") +
                    listOf("[1]", "[2]", "[1, 2]").map { """{ "type": "ListProperty", "valueList": $it }""" } +
                    properties("true")
            ),
            arguments(
                "a ListRelationship, as an array",
                properties("\"text\"") +
                    listOf("urn:a:1", "urn:a:2")
                        .map { """{ "type": "ListRelationship", "objectList": [{ "object": "$it" }] }""" }
            ),
            arguments(
                "a JsonProperty",
                listOf("""{ "a": 2 }""", """{ "a": 10 }""")
                    .map { """{ "type": "JsonProperty", "json": $it }""" }
            ),
            arguments(
                "a member of a JsonProperty",
                listOf("2", "10", "\"text\"", """{ "b": 1 }""", "[5]", "true")
                    .map { """{ "type": "JsonProperty", "json": { "a": $it } }""" },
                "attribute[a]",
                jsonKeys = onAttribute
            ),
            arguments(
                "a LanguageProperty, by its first stored string",
                listOf("apple" to "z", "Banana" to "a").map { (fr, en) ->
                    """{ "type": "LanguageProperty", "languageMap": { "fr": "$fr", "en": "$en" } }"""
                } + properties("""{ "a": 1 }""")
            ),
            arguments(
                "a language of a LanguageProperty",
                listOf("z" to "apple", "a" to "Banana").map { (fr, en) ->
                    """{ "type": "LanguageProperty", "languageMap": { "fr": "$fr", "en": "$en" } }"""
                },
                "attribute[en]",
                langProperties = onAttribute
            )
        )
    }
}
