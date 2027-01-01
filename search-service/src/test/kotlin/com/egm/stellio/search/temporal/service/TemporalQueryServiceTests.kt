package com.egm.stellio.search.temporal.service

import arrow.core.left
import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.common.model.OrderingParams
import com.egm.stellio.search.entity.model.Attribute
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.service.EntityAttributeService
import com.egm.stellio.search.entity.service.EntityQueryService
import com.egm.stellio.search.scope.ScopeInstanceResult
import com.egm.stellio.search.scope.ScopeService
import com.egm.stellio.search.support.EMPTY_JSON_PAYLOAD
import com.egm.stellio.search.support.EMPTY_PAYLOAD
import com.egm.stellio.search.support.buildDefaultQueryParams
import com.egm.stellio.search.support.buildDefaultTestTemporalQuery
import com.egm.stellio.search.support.gimmeEntityPayload
import com.egm.stellio.search.support.gimmeTemporalEntitiesQuery
import com.egm.stellio.search.temporal.model.AttributeInstanceResult
import com.egm.stellio.search.temporal.model.FullAttributeInstanceResult
import com.egm.stellio.search.temporal.model.SimplifiedAttributeInstanceResult
import com.egm.stellio.search.temporal.model.TemporalEntitiesQueryFromGet
import com.egm.stellio.search.temporal.model.TemporalQuery
import com.egm.stellio.search.temporal.util.TemporalRepresentation
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.AttributeProjection
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.NGSILD_CREATED_AT_TERM
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.queryparameter.PaginationQuery
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.AUTHZ_TEST_COMPOUND_CONTEXT
import com.egm.stellio.shared.util.AUTHZ_TEST_CONTEXT
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.ErrorMessages.Entity.entityNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.unavailableCollationMessage
import com.egm.stellio.shared.util.INCOMING_IRI
import com.egm.stellio.shared.util.NGSILD_TEST_CORE_CONTEXT
import com.egm.stellio.shared.util.OUTGOING_IRI
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.ngsiLdDateTime
import com.egm.stellio.shared.util.shouldFailWith
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.toUri
import com.ninjasquad.springmockk.MockkBean
import io.mockk.called
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.ActiveProfiles
import java.net.URI
import java.time.ZonedDateTime

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, classes = [TemporalQueryService::class])
@ActiveProfiles("test")
@ExperimentalCoroutinesApi
class TemporalQueryServiceTests {

    @Autowired
    private lateinit var temporalQueryService: TemporalQueryService

    @MockkBean
    private lateinit var entityQueryService: EntityQueryService

    @MockkBean
    private lateinit var scopeService: ScopeService

    @MockkBean
    private lateinit var attributeInstanceService: AttributeInstanceService

    @MockkBean
    private lateinit var entityAttributeService: EntityAttributeService

    @MockkBean
    private lateinit var authorizationService: AuthorizationService

    @MockkBean
    private lateinit var applicationProperties: ApplicationProperties

    private val now = ngsiLdDateTime()

    private val entityUri = "urn:ngsi-ld:BeeHive:TESTC".toUri()

    @BeforeEach
    fun mockApplicationProperties() {
        every {
            applicationProperties.contexts
        } returns ApplicationProperties.Contexts(
            NGSILD_TEST_CORE_CONTEXT,
            AUTHZ_TEST_CONTEXT,
            AUTHZ_TEST_COMPOUND_CONTEXT
        )
    }

    @Test
    fun `queryTemporalEntity should return an API exception when the entity does not exist`() = runTest {
        coEvery {
            entityQueryService.retrieve(any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(entityUri.toString())).left()

        temporalQueryService.queryTemporalEntity(
            entityUri,
            TemporalEntitiesQueryFromGet(
                entitiesQuery = buildDefaultQueryParams(),
                temporalQuery = buildDefaultTestTemporalQuery(),
                temporalRepresentation = TemporalRepresentation.TEMPORAL_VALUES,
                withAudit = false
            )
        ).fold({
            assertInstanceOf(ResourceNotFoundException::class.java, it)
            assertEquals("Entity $entityUri does not exist", it.message)
        }, {
            fail("it should have returned an API exception if the entity does not exist")
        })
    }

    @Test
    fun `queryTemporalEntity should query a temporal entity as requested by query params`() = runTest {
        val attributes =
            listOf(INCOMING_IRI, OUTGOING_IRI).map {
                Attribute(
                    entityId = entityUri,
                    attributeName = it,
                    attributeValueType = Attribute.AttributeValueType.NUMBER,
                    createdAt = now,
                    payload = EMPTY_JSON_PAYLOAD
                )
            }

        coEvery { entityQueryService.retrieve(any<URI>(), false) } returns gimmeEntityPayload().right()
        coEvery { authorizationService.userCanReadEntity(any()) } returns Unit.right()
        coEvery { entityAttributeService.getForEntity(any(), any(), any(), any(), any()) } returns attributes
        coEvery { scopeService.retrieveHistory(any(), any(), fetchLimit = any()) } returns
            emptyList<ScopeInstanceResult>().right()
        coEvery {
            attributeInstanceService.search(any(), any<List<Attribute>>(), fetchLimit = any())
        } returns
            listOf(
                FullAttributeInstanceResult(attributes[0].id, EMPTY_PAYLOAD, now, NGSILD_CREATED_AT_TERM, null),
                FullAttributeInstanceResult(attributes[1].id, EMPTY_PAYLOAD, now, NGSILD_CREATED_AT_TERM, null)
            ).right()

        temporalQueryService.queryTemporalEntity(
            entityUri,
            TemporalEntitiesQueryFromGet(
                temporalQuery = buildDefaultTestTemporalQuery(
                    timerel = TemporalQuery.Timerel.AFTER,
                    timeAt = ZonedDateTime.parse("2019-10-17T07:31:39Z")
                ),
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 0, offset = 50),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        )

        coVerify {
            entityQueryService.retrieve(entityUri, false)
            authorizationService.userCanReadEntity(entityUri)
            entityAttributeService.getForEntity(entityUri, emptySet(), emptySet(), emptySet(), false)
            attributeInstanceService.search(
                match { temporalEntitiesQuery ->
                    temporalEntitiesQuery.temporalQuery.timerel == TemporalQuery.Timerel.AFTER &&
                        temporalEntitiesQuery.temporalQuery.timeAt!!.isEqual(
                            ZonedDateTime.parse("2019-10-17T07:31:39Z")
                        )
                },
                any<List<Attribute>>(),
                fetchLimit = any()
            )
            scopeService.retrieveHistory(listOf(entityUri), any(), fetchLimit = any())
        }
    }

    @ParameterizedTest
    @CsvSource("0,false", "1,false", "2,false", "3,true")
    fun `queryTemporalEntity should flag only pages with remaining instances`(
        instanceCount: Int,
        expectedHasMore: Boolean
    ) = runTest {
        val attributes = listOf(INCOMING_IRI, OUTGOING_IRI).map {
            Attribute(
                entityId = entityUri,
                attributeName = it,
                attributeValueType = Attribute.AttributeValueType.NUMBER,
                createdAt = now,
                payload = EMPTY_JSON_PAYLOAD
            )
        }
        val instances = attributes.flatMapIndexed { index, attribute ->
            List(instanceCount) { instance ->
                val time = now.plusDays(index * 10L + instance)
                FullAttributeInstanceResult(attribute.id, EMPTY_PAYLOAD, time, NGSILD_CREATED_AT_TERM, null)
            }
        }
        coEvery { entityQueryService.retrieve(any<URI>(), false) } returns gimmeEntityPayload().right()
        coEvery { authorizationService.userCanReadEntity(any()) } returns Unit.right()
        coEvery { entityAttributeService.getForEntity(any(), any(), any(), any(), any()) } returns attributes
        coEvery { scopeService.retrieveHistory(any(), any(), fetchLimit = any()) } returns
            emptyList<ScopeInstanceResult>().right()
        val query = gimmeTemporalEntitiesQuery(TemporalQuery(instanceLimit = 2, offsetN = 4))
        coEvery { attributeInstanceService.search(query, any<List<Attribute>>(), fetchLimit = 3) } returns
            instances.right()

        val (entity, hasMore) = temporalQueryService.queryTemporalEntity(entityUri, query).shouldSucceedAndResult()
        assertEquals(expectedHasMore, hasMore)
        val returnedAttributes = entity.getAttributes()
        attributes.forEach { attribute ->
            assertThat(returnedAttributes[attribute.attributeName].orEmpty()).hasSize(minOf(instanceCount, 2))
        }
    }

    @Test
    fun `queryTemporalEntity should retrieve a temporal entity as requested by pick and omit params`() = runTest {
        val attributes =
            listOf(INCOMING_IRI, OUTGOING_IRI).map {
                Attribute(
                    entityId = entityUri,
                    attributeName = it,
                    attributeValueType = Attribute.AttributeValueType.NUMBER,
                    createdAt = now,
                    payload = EMPTY_JSON_PAYLOAD
                )
            }

        coEvery { entityQueryService.retrieve(any<URI>(), false) } returns gimmeEntityPayload().right()
        coEvery { authorizationService.userCanReadEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.getForEntity(any(), any(), any(), any(), any())
        } returns listOf(attributes[0])
        coEvery {
            attributeInstanceService.search(any(), any<List<Attribute>>(), fetchLimit = any())
        } returns listOf(
            FullAttributeInstanceResult(attributes[0].id, EMPTY_PAYLOAD, now, NGSILD_CREATED_AT_TERM, null)
        ).right()

        temporalQueryService.queryTemporalEntity(
            entityUri,
            TemporalEntitiesQueryFromGet(
                temporalQuery = buildDefaultTestTemporalQuery(
                    timerel = TemporalQuery.Timerel.AFTER,
                    timeAt = ZonedDateTime.parse("2019-10-17T07:31:39Z")
                ),
                expandedPickOmitAttributes = Pair(setOf(INCOMING_IRI), setOf(OUTGOING_IRI)),
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 0, offset = 50),
                    pick = listOf(AttributeProjection(INCOMING_IRI)),
                    omit = listOf(AttributeProjection(OUTGOING_IRI)),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        )

        coVerify {
            entityQueryService.retrieve(entityUri, false)
            authorizationService.userCanReadEntity(entityUri)
            entityAttributeService.getForEntity(entityUri, setOf(INCOMING_IRI), setOf(OUTGOING_IRI), emptySet(), false)
            attributeInstanceService.search(
                any(),
                match<List<Attribute>> { it.size == 1 && it[0].attributeName == INCOMING_IRI },
                fetchLimit = any()
            )
            scopeService wasNot called
        }
    }

    @Test
    fun `queryTemporalEntity should not retrieve the scope history if attrs is provided`() = runTest {
        val attribute = Attribute(
            entityId = entityUri,
            attributeName = INCOMING_IRI,
            attributeValueType = Attribute.AttributeValueType.NUMBER,
            createdAt = now,
            payload = EMPTY_JSON_PAYLOAD
        )

        coEvery { entityQueryService.retrieve(any<URI>(), false) } returns gimmeEntityPayload().right()
        coEvery { authorizationService.userCanReadEntity(any()) } returns Unit.right()
        coEvery { entityAttributeService.getForEntity(any(), any(), any(), any(), any()) } returns listOf(attribute)
        coEvery {
            attributeInstanceService.search(any(), any<List<Attribute>>(), fetchLimit = any())
        } returns listOf(
            FullAttributeInstanceResult(attribute.id, EMPTY_PAYLOAD, now, NGSILD_CREATED_AT_TERM, null)
        ).right()

        temporalQueryService.queryTemporalEntity(
            entityUri,
            TemporalEntitiesQueryFromGet(
                temporalQuery = buildDefaultTestTemporalQuery(),
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 0, offset = 50),
                    attrs = setOf(INCOMING_IRI),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldSucceed()

        coVerify { scopeService wasNot called }
    }

    @Test
    fun `calculateOldestTimestamp should not return an oldest timestamp outside an aggregation query`() = runTest {
        val origin = temporalQueryService.calculateOldestTimestamp(
            entityUri,
            TemporalEntitiesQueryFromGet(
                temporalQuery = buildDefaultTestTemporalQuery(),
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 0, offset = 50),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            ),
            emptyList()
        )

        assertNull(origin)
    }

    @Test
    fun `calculateOldestTimestamp should return timeAt as the oldest timestamp when provided`() = runTest {
        val origin = temporalQueryService.calculateOldestTimestamp(
            entityUri,
            TemporalEntitiesQueryFromGet(
                temporalQuery = buildDefaultTestTemporalQuery(
                    timerel = TemporalQuery.Timerel.AFTER,
                    timeAt = now
                ),
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 0, offset = 50),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            ),
            emptyList()
        )

        assertNotNull(origin)
        assertEquals(now, origin)
    }

    @Test
    fun `calculateOldestTimestamp should return the oldest timestamp from the DB when none is provided`() = runTest {
        coEvery {
            attributeInstanceService.selectOldestDate(any(), any())
        } returns ZonedDateTime.parse("2023-09-03T12:34:56Z")
        coEvery {
            scopeService.selectOldestDate(any(), any())
        } returns ZonedDateTime.parse("2023-09-03T14:22:55Z")

        val origin = temporalQueryService.calculateOldestTimestamp(
            entityUri,
            TemporalEntitiesQueryFromGet(
                temporalQuery = buildDefaultTestTemporalQuery(),
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 0, offset = 50),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            ),
            emptyList()
        )

        assertNotNull(origin)
        assertEquals(ZonedDateTime.parse("2023-09-03T12:34:56Z"), origin)
    }

    @Test
    fun `calculateOldestTimestamp should ignore the scope if attrs is provided`() = runTest {
        coEvery {
            attributeInstanceService.selectOldestDate(any(), any())
        } returns ZonedDateTime.parse("2023-09-03T12:34:56Z")

        val origin = temporalQueryService.calculateOldestTimestamp(
            entityUri,
            TemporalEntitiesQueryFromGet(
                temporalQuery = buildDefaultTestTemporalQuery(),
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 0, offset = 50),
                    attrs = setOf(INCOMING_IRI),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            ),
            emptyList()
        )

        assertEquals(ZonedDateTime.parse("2023-09-03T12:34:56Z"), origin)
        coVerify { scopeService wasNot called }
    }

    fun initializeQueryTemporalEntitiesMocks(attribute: Attribute) {
        coEvery { authorizationService.getAccessRightWithClauseAndFilter() } returns null
        coEvery { entityQueryService.queryEntities(any(), any(), null) } returns listOf(entityUri)
        coEvery { entityQueryService.queryEntitiesCount(any(), any(), any()) } returns 1.right()
        coEvery { scopeService.retrieveHistory(any(), any(), fetchLimit = any()) } returns
            emptyList<ScopeInstanceResult>().right()
        coEvery {
            entityAttributeService.getForEntities(any(), any(), any(), any())
        } returns listOf(attribute)
        coEvery { entityQueryService.retrieve(any<URI>(), false) } returns gimmeEntityPayload().right()
    }

    @Test
    fun `queryTemporalEntities should fail if the collation is not available in the database`() = runTest {
        val ordering = OrderingParams.fromUnparsedParams(listOf("id"), "und-u-kn", APIC_COMPOUND_CONTEXTS)
            .shouldSucceedAndResult()
        val unavailableCollation = BadRequestDataException(unavailableCollationMessage("und-u-kn"))
        coEvery { entityQueryService.checkCollation(any()) } returns unavailableCollation.left()

        temporalQueryService.queryTemporalEntities(
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    ordering = ordering,
                    paginationQuery = PaginationQuery(limit = 2, offset = 2),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldFailWith { it == unavailableCollation }

        coVerify(exactly = 0) { entityQueryService.queryEntities(any(), any(), any()) }
    }

    @Test
    fun `queryTemporalEntities should query temporal entities as requested by query params`() = runTest {
        val attribute = Attribute(
            entityId = entityUri,
            attributeName = INCOMING_IRI,
            attributeValueType = Attribute.AttributeValueType.NUMBER,
            createdAt = now,
            payload = EMPTY_JSON_PAYLOAD
        )

        initializeQueryTemporalEntitiesMocks(attribute)
        coEvery {
            attributeInstanceService.search(any(), any<List<Attribute>>(), fetchLimit = any())
        } returns
            listOf(
                SimplifiedAttributeInstanceResult(
                    attributeUuid = attribute.id,
                    value = 2.0,
                    time = ngsiLdDateTime()
                )
            ).right()

        temporalQueryService.queryTemporalEntities(
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    typeSelection = "$BEEHIVE_IRI,$APIARY_IRI",
                    paginationQuery = PaginationQuery(limit = 2, offset = 2),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timerel = TemporalQuery.Timerel.BEFORE,
                    timeAt = ZonedDateTime.parse("2019-10-17T07:31:39Z")
                ),
                temporalRepresentation = TemporalRepresentation.TEMPORAL_VALUES,
                withAudit = false
            )
        )

        coVerify {
            entityAttributeService.getForEntities(listOf(entityUri), emptySet(), emptySet(), emptySet())
            attributeInstanceService.search(
                match { temporalEntitiesQuery ->
                    temporalEntitiesQuery.temporalQuery.timerel == TemporalQuery.Timerel.BEFORE &&
                        temporalEntitiesQuery.temporalQuery.timeAt!!.isEqual(
                            ZonedDateTime.parse("2019-10-17T07:31:39Z")
                        )
                },
                any<List<Attribute>>(),
                fetchLimit = any()
            )
            entityQueryService.queryEntitiesCount(
                EntitiesQueryFromGet(
                    typeSelection = "$BEEHIVE_IRI,$APIARY_IRI",
                    paginationQuery = PaginationQuery(limit = 2, offset = 2),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                false,
                any()
            )
            scopeService.retrieveHistory(listOf(entityUri), any(), fetchLimit = any())
        }
    }

    @Test
    fun `queryTemporalEntities should query temporal entities as requested by pick and omit params`() = runTest {
        val attribute = Attribute(
            entityId = entityUri,
            attributeName = INCOMING_IRI,
            attributeValueType = Attribute.AttributeValueType.NUMBER,
            createdAt = now,
            payload = EMPTY_JSON_PAYLOAD
        )

        initializeQueryTemporalEntitiesMocks(attribute)
        coEvery {
            attributeInstanceService.search(any(), any<List<Attribute>>(), fetchLimit = any())
        } returns
            listOf(
                SimplifiedAttributeInstanceResult(
                    attributeUuid = attribute.id,
                    value = 2.0,
                    time = ngsiLdDateTime()
                )
            ).right()

        temporalQueryService.queryTemporalEntities(
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    typeSelection = "$BEEHIVE_IRI,$APIARY_IRI",
                    paginationQuery = PaginationQuery(limit = 2, offset = 2),
                    pick = listOf(AttributeProjection(INCOMING_IRI)),
                    omit = listOf(AttributeProjection(OUTGOING_IRI)),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                Pair(setOf(INCOMING_IRI), setOf(OUTGOING_IRI)),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timerel = TemporalQuery.Timerel.BEFORE,
                    timeAt = ZonedDateTime.parse("2019-10-17T07:31:39Z")
                ),
                temporalRepresentation = TemporalRepresentation.TEMPORAL_VALUES,
                withAudit = false
            )
        )

        coVerify {
            entityAttributeService.getForEntities(
                listOf(entityUri),
                setOf(INCOMING_IRI),
                setOf(OUTGOING_IRI),
                emptySet()
            )
            scopeService wasNot called
        }
    }

    @Test
    fun `queryTemporalEntities should not return any entity when no attribute matches the temporal query`() = runTest {
        val attribute = Attribute(
            entityId = entityUri,
            attributeName = INCOMING_IRI,
            attributeValueType = Attribute.AttributeValueType.NUMBER,
            createdAt = now,
            payload = EMPTY_JSON_PAYLOAD
        )

        initializeQueryTemporalEntitiesMocks(attribute)
        coEvery {
            attributeInstanceService.search(any(), any<List<Attribute>>(), fetchLimit = any())
        } returns emptyList<AttributeInstanceResult>().right()

        temporalQueryService.queryTemporalEntities(
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    typeSelection = "$BEEHIVE_IRI,$APIARY_IRI",
                    paginationQuery = PaginationQuery(limit = 2, offset = 2),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timerel = TemporalQuery.Timerel.BEFORE,
                    timeAt = ZonedDateTime.parse("2019-10-17T07:31:39Z"),
                    aggrMethods = listOf(TemporalQuery.Aggregate.AVG)
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            )
        )
            .fold({
                fail("it should not have thrown an error")
            }, {
                assertThat(it.first).isEmpty()
            })
    }

    private fun gimmeEntityPayload() =
        gimmeEntityPayload(
            entityId = entityUri,
            payload = loadSampleData("beehive_expanded.jsonld")
        )
}
