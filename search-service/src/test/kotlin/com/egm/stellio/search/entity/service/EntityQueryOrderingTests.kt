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
import org.junit.jupiter.params.provider.CsvSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate
import org.springframework.data.r2dbc.core.delete
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.ActiveProfiles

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
        paginationQuery: PaginationQuery = PaginationQuery(offset = 0, limit = 30)
    ): List<String> {
        val ordering = OrderingParams.fromUnparsedParams(orderBy.split(','), collation, APIC_COMPOUND_CONTEXTS)
            .shouldSucceedAndResult()
        return entityQueryService.queryEntities(
            EntitiesQueryFromGet(
                ordering = ordering,
                paginationQuery = paginationQuery,
                contexts = APIC_COMPOUND_CONTEXTS
            ),
            null
        ).map { it.toString() }
    }
}
