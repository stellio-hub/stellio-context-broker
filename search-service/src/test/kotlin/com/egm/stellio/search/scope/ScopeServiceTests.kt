package com.egm.stellio.search.scope

import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.search.entity.model.FailedAttributeOperationResult
import com.egm.stellio.search.entity.model.OperationType
import com.egm.stellio.search.entity.model.SucceededAttributeOperationResult
import com.egm.stellio.search.entity.service.EntityQueryService
import com.egm.stellio.search.entity.service.EntityService
import com.egm.stellio.search.entity.util.toExpandedAttributeInstance
import com.egm.stellio.search.support.WithKafkaContainer
import com.egm.stellio.search.support.WithTimescaleContainer
import com.egm.stellio.search.support.buildDefaultTestTemporalQuery
import com.egm.stellio.search.temporal.model.AttributeInstance.TemporalProperty
import com.egm.stellio.search.temporal.model.TemporalEntitiesQueryFromGet
import com.egm.stellio.search.temporal.model.TemporalQuery
import com.egm.stellio.search.temporal.util.TemporalRepresentation
import com.egm.stellio.shared.model.NGSILD_NULL
import com.egm.stellio.shared.model.NGSILD_SCOPE_IRI
import com.egm.stellio.shared.model.getScopes
import com.egm.stellio.shared.queryparameter.PaginationQuery
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.ErrorMessages.Scope.SCOPE_DOES_NOT_EXIST_MESSAGE
import com.egm.stellio.shared.util.JsonLdUtils
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.ngsiLdDateTime
import com.egm.stellio.shared.util.sampleDataToNgsiLdEntity
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.shouldSucceedWith
import com.egm.stellio.shared.util.toUri
import com.ninjasquad.springmockk.MockkBean
import io.mockk.coEvery
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertInstanceOf
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.MethodSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate
import org.springframework.data.r2dbc.core.delete
import org.springframework.test.context.ActiveProfiles
import java.time.ZonedDateTime
import java.util.stream.Stream

@SpringBootTest
@ActiveProfiles("test")
class ScopeServiceTests : WithTimescaleContainer, WithKafkaContainer() {

    @Autowired
    private lateinit var scopeService: ScopeService

    @Autowired
    private lateinit var entityService: EntityService

    @Autowired
    private lateinit var entityQueryService: EntityQueryService

    @Autowired
    private lateinit var r2dbcEntityTemplate: R2dbcEntityTemplate

    @MockkBean
    private lateinit var authorizationService: AuthorizationService

    private val beehiveTestCId = "urn:ngsi-ld:BeeHive:TESTC".toUri()

    @AfterEach
    fun clearEntityPayloadTable() {
        r2dbcEntityTemplate.delete<Entity>().from("entity_payload").all().block()
    }

    @Suppress("unused")
    private fun generateScopes(): Stream<Arguments> =
        Stream.of(
            Arguments.of(
                "beehive_with_scope.jsonld",
                listOf("/B", "/C"),
                OperationType.APPEND_ATTRIBUTES,
                listOf("/A", "/B", "/C")
            ),
            Arguments.of(
                "beehive_with_scope.jsonld",
                listOf("/B", "/C"),
                OperationType.MERGE_ENTITY,
                listOf("/A", "/B", "/C")
            ),
            Arguments.of(
                "beehive_with_scope.jsonld",
                listOf("/B", "/C"),
                OperationType.APPEND_ATTRIBUTES_OVERWRITE_ALLOWED,
                listOf("/B", "/C")
            ),
            Arguments.of(
                "beehive_with_scope.jsonld",
                listOf("/B", "/C"),
                OperationType.MERGE_ENTITY_OVERWRITE_ALLOWED,
                listOf("/B", "/C")
            ),
            Arguments.of(
                "beehive_with_scope.jsonld",
                listOf("/B", "/C"),
                OperationType.UPDATE_ATTRIBUTES,
                listOf("/B", "/C")
            ),
            Arguments.of(
                "beehive_minimal.jsonld",
                listOf("/B", "/C"),
                OperationType.UPDATE_ATTRIBUTES,
                null
            )
        )

    @ParameterizedTest
    @MethodSource("generateScopes")
    fun `update should persist scopes according to the requested operation type`(
        initialEntity: String,
        inputScopes: List<String>,
        operationType: OperationType,
        expectedScopes: List<String>?
    ) = runTest {
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()
        loadSampleData(initialEntity)
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, ngsiLdDateTime()) }

        val expandedAttributes = JsonLdUtils.expandAttributes(
            """
            { 
                "scope": [${inputScopes.joinToString(",") { "\"$it\"" }}]
            }
            """.trimIndent(),
            APIC_COMPOUND_CONTEXTS
        )

        scopeService.update(
            beehiveTestCId,
            expandedAttributes[NGSILD_SCOPE_IRI]!!,
            ngsiLdDateTime(),
            operationType
        ).shouldSucceedWith {
            if (expectedScopes != null) {
                assertInstanceOf<SucceededAttributeOperationResult>(it)
                assertEquals(expectedScopes, it.newExpandedValue.getScopes())
            } else {
                assertInstanceOf<FailedAttributeOperationResult>(it)
                assertEquals(SCOPE_DOES_NOT_EXIST_MESSAGE, it.errorMessage)
            }
        }

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertEquals(expectedScopes, it.scopes)
                val scopesInEntity = it.payload.toExpandedAttributeInstance().getScopes()
                assertEquals(expectedScopes, scopesInEntity)
            }
    }

    @Test
    fun `update should not duplicate a scope value repeated within the same append fragment`() = runTest {
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()
        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, ngsiLdDateTime()) }

        val expandedAttributes = JsonLdUtils.expandAttributes(
            """{ "scope": ["/B", "/B"] }""",
            APIC_COMPOUND_CONTEXTS
        )

        scopeService.update(
            beehiveTestCId,
            expandedAttributes[NGSILD_SCOPE_IRI]!!,
            ngsiLdDateTime(),
            OperationType.APPEND_ATTRIBUTES
        ).shouldSucceedWith { assertNotNull(it) }

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertEquals(listOf("/A", "/B"), it.scopes)
            }
    }

    @ParameterizedTest
    @EnumSource(
        OperationType::class,
        names = ["UPDATE_ATTRIBUTES", "APPEND_ATTRIBUTES_OVERWRITE_ALLOWED", "MERGE_ENTITY_OVERWRITE_ALLOWED"]
    )
    fun `update should not duplicate a scope value in the payload when replacing scopes`(
        operationType: OperationType
    ) = runTest {
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()
        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, ngsiLdDateTime()) }

        val expandedAttributes = JsonLdUtils.expandAttributes(
            """{ "scope": ["/B", "/B"] }""",
            APIC_COMPOUND_CONTEXTS
        )

        scopeService.update(
            beehiveTestCId,
            expandedAttributes[NGSILD_SCOPE_IRI]!!,
            ngsiLdDateTime(),
            operationType
        ).shouldSucceedWith { assertNotNull(it) }

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertEquals(listOf("/B"), it.scopes)
                assertEquals(listOf("/B"), it.payload.toExpandedAttributeInstance().getScopes())
            }
    }

    private suspend fun createScopeHistory() {
        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, ngsiLdDateTime()) }
        scopeService.addHistoryEntry(
            beehiveTestCId,
            listOf("/A", "/B/C"),
            TemporalProperty.MODIFIED_AT,
            ngsiLdDateTime()
        ).shouldSucceed()
    }

    @Test
    fun `retrieveHistory should return the history of scopes`() = runTest {
        createScopeHistory()

        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(timeproperty = TemporalProperty.MODIFIED_AT),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldSucceedAndResult()

        assertEquals(1, scopeHistoryEntries.size)
        assertThat(scopeHistoryEntries).allMatch {
            it as FullScopeInstanceResult
            it.scopes == listOf("/A", "/B/C") &&
                it.timeproperty == TemporalProperty.MODIFIED_AT.propertyName
        }
    }

    @Test
    fun `retrieveHistory should return the history of scopes with a time interval`() = runTest {
        createScopeHistory()

        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.MODIFIED_AT,
                    timerel = TemporalQuery.Timerel.BEFORE,
                    timeAt = ngsiLdDateTime()
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldSucceedAndResult()

        assertEquals(1, scopeHistoryEntries.size)
        assertThat(scopeHistoryEntries).allMatch {
            it as FullScopeInstanceResult
            it.scopes == listOf("/A", "/B/C") &&
                it.timeproperty == TemporalProperty.MODIFIED_AT.propertyName
        }
    }

    @Test
    fun `retrieveHistory should return the history of scopes with aggregated values`() = runTest {
        createScopeHistory()

        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.MODIFIED_AT,
                    timerel = TemporalQuery.Timerel.BEFORE,
                    timeAt = ngsiLdDateTime(),
                    aggrMethods = listOf(TemporalQuery.Aggregate.SUM),
                    aggrPeriodDuration = "PT1S"
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            ),
            ngsiLdDateTime().minusHours(1)
        ).shouldSucceedAndResult()

        assertEquals(1, scopeHistoryEntries.size)
        assertThat(scopeHistoryEntries).allMatch {
            it as AggregatedScopeInstanceResult
            it.values.size == 1 &&
                it.values[0].aggregate == TemporalQuery.Aggregate.SUM &&
                it.values[0].value as Long == 2L
        }
    }

    @Test
    fun `retrieveHistory should return the history of scopes with aggregated values on whole time range`() = runTest {
        createScopeHistory()

        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.MODIFIED_AT,
                    timerel = TemporalQuery.Timerel.BEFORE,
                    timeAt = ngsiLdDateTime(),
                    aggrMethods = listOf(TemporalQuery.Aggregate.SUM),
                    aggrPeriodDuration = "PT0S"
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            ),
            ngsiLdDateTime().minusHours(1)
        ).shouldSucceedAndResult()

        assertEquals(1, scopeHistoryEntries.size)
        assertThat(scopeHistoryEntries).allMatch {
            it as AggregatedScopeInstanceResult
            it.values.size == 1 &&
                it.values[0].aggregate == TemporalQuery.Aggregate.SUM &&
                it.values[0].value as Long == 2L
        }
    }

    @Test
    fun `retrieveHistory should return aggregated scopes over the whole time range without interval`() =
        runTest {
            createScopeHistory()

            val scopeHistoryEntries = scopeService.retrieveHistory(
                listOf(beehiveTestCId),
                TemporalEntitiesQueryFromGet(
                    EntitiesQueryFromGet(
                        paginationQuery = PaginationQuery(limit = 100, offset = 0),
                        contexts = APIC_COMPOUND_CONTEXTS
                    ),
                    temporalQuery = buildDefaultTestTemporalQuery(
                        timeproperty = TemporalProperty.MODIFIED_AT,
                        aggrMethods = listOf(TemporalQuery.Aggregate.SUM),
                        aggrPeriodDuration = "PT0S"
                    ),
                    temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                    withAudit = false
                ),
                ngsiLdDateTime().minusHours(1)
            ).shouldSucceedAndResult()

            assertEquals(1, scopeHistoryEntries.size)
            assertThat(scopeHistoryEntries).allMatch {
                it as AggregatedScopeInstanceResult
                it.values.size == 1 &&
                    it.values[0].aggregate == TemporalQuery.Aggregate.SUM &&
                    it.values[0].value as Long == 2L
            }
        }

    @Test
    fun `retrieveHistory should apply offsets and page limits independently to each entity`() = runTest {
        val start = ZonedDateTime.parse("2024-08-01T00:00:00Z")
        val otherId = "urn:ngsi-ld:BeeHive:scope-pagination".toUri()
        val sample = loadSampleData("beehive_with_scope.jsonld")
        for (entityId in listOf(beehiveTestCId, otherId)) {
            sample.replace(beehiveTestCId.toString(), entityId.toString()).sampleDataToNgsiLdEntity()
                .map { entityService.createEntityPayload(it.second, it.first, start) }.shouldSucceed()
            (0..3).forEach { index ->
                scopeService.addHistoryEntry(
                    entityId,
                    listOf("/scope$index"),
                    TemporalProperty.MODIFIED_AT,
                    start.plusDays(index.toLong())
                ).shouldSucceed()
            }
        }
        for (descending in listOf(false, true)) {
            val query = TemporalEntitiesQueryFromGet(
                entitiesQuery = EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = TemporalQuery(
                    timeproperty = TemporalProperty.MODIFIED_AT,
                    instanceLimit = 2,
                    offsetN = 1,
                    lastN = if (descending) 2 else null
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
            val results = scopeService.retrieveHistory(listOf(beehiveTestCId, otherId), query)
                .shouldSucceedAndResult().groupBy { it.entityId }
            assertEquals(setOf(beehiveTestCId, otherId), results.keys)
            results.values.forEach { instances ->
                val days = if (descending) listOf(2L, 1L) else listOf(1L, 2L)
                assertEquals(days.map { start.plusDays(it) }, instances.map { it.getComparableTime() })
            }
        }
    }

    @Test
    fun `retrieveHistory should return the last n instances of history of scopes with aggregated values`() = runTest {
        createScopeHistory()

        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.MODIFIED_AT,
                    timerel = TemporalQuery.Timerel.BEFORE,
                    timeAt = ngsiLdDateTime(),
                    aggrMethods = listOf(TemporalQuery.Aggregate.SUM),
                    aggrPeriodDuration = "PT1S",
                    instanceLimit = 1,
                    lastN = 1
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            ),
            ngsiLdDateTime().minusHours(1)
        ).shouldSucceedAndResult()

        assertEquals(1, scopeHistoryEntries.size)
        assertThat(scopeHistoryEntries).allMatch {
            it as AggregatedScopeInstanceResult
            it.values.size == 1 &&
                it.values[0].aggregate == TemporalQuery.Aggregate.SUM
        }
    }

    @Test
    fun `retrieveHistory should include the lower bound of the interval with the after timerel`() = runTest {
        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, ngsiLdDateTime()) }
        scopeService.addHistoryEntry(
            beehiveTestCId,
            listOf("/A", "/B/C"),
            TemporalProperty.MODIFIED_AT,
            ZonedDateTime.parse("2024-08-13T00:00:00Z")
        ).shouldSucceed()
        scopeService.addHistoryEntry(
            beehiveTestCId,
            listOf("/B/C"),
            TemporalProperty.MODIFIED_AT,
            ZonedDateTime.parse("2024-08-14T00:00:00Z")
        ).shouldSucceed()

        scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.MODIFIED_AT,
                    timerel = TemporalQuery.Timerel.AFTER,
                    timeAt = ZonedDateTime.parse("2024-08-13T00:00:00Z"),
                    instanceLimit = 5
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            ),
            ngsiLdDateTime().minusHours(1)
        ).shouldSucceedWith {
            assertEquals(2, it.size)
        }
    }

    @Test
    fun `retrieveHistory should exclude the upper bound of the interval with the between timerel`() = runTest {
        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, ngsiLdDateTime()) }
        scopeService.addHistoryEntry(
            beehiveTestCId,
            listOf("/A", "/B/C"),
            TemporalProperty.MODIFIED_AT,
            ZonedDateTime.parse("2024-08-13T00:00:00Z")
        ).shouldSucceed()
        scopeService.addHistoryEntry(
            beehiveTestCId,
            listOf("/B/C"),
            TemporalProperty.MODIFIED_AT,
            ZonedDateTime.parse("2024-08-14T00:00:00Z")
        ).shouldSucceed()
        scopeService.addHistoryEntry(
            beehiveTestCId,
            listOf("/C/D"),
            TemporalProperty.MODIFIED_AT,
            ZonedDateTime.parse("2024-08-15T00:00:00Z")
        ).shouldSucceed()

        scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.MODIFIED_AT,
                    timerel = TemporalQuery.Timerel.BETWEEN,
                    timeAt = ZonedDateTime.parse("2024-08-13T00:00:00Z"),
                    endTimeAt = ZonedDateTime.parse("2024-08-15T00:00:00Z"),
                    instanceLimit = 5
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            ),
            ngsiLdDateTime().minusHours(1)
        ).shouldSucceedWith {
            assertEquals(2, it.size)
            (it as List<FullScopeInstanceResult>).forEach { result ->
                assertNotEquals(ZonedDateTime.parse("2024-08-15T00:00:00Z"), result.time)
            }
        }
    }

    @Test
    fun `delete should remove the scope and keep the scope history`() = runTest {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()

        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntity(it.second, it.first).shouldSucceed() }

        scopeService.delete(beehiveTestCId).shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId).shouldSucceedWith {
            assertNull(it.payload.toExpandedAttributeInstance().getScopes())
            assertNull(it.scopes)
        }
        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.CREATED_AT,
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldSucceedAndResult()
        assertThat(scopeHistoryEntries).hasSize(1)

        val deletedScopeEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.DELETED_AT,
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldSucceedAndResult()
        assertThat(deletedScopeEntries).singleElement()
            .extracting("scopes").isEqualTo(listOf(NGSILD_NULL))
    }

    @Test
    fun `permanentlyDelete should remove the scope, and clear its history`() = runTest {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()

        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntity(it.second, it.first).shouldSucceed() }

        scopeService.permanentlyDelete(beehiveTestCId, ngsiLdDateTime()).shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId).shouldSucceedWith {
            assertNull(it.payload.toExpandedAttributeInstance().getScopes())
            assertNull(it.scopes)
        }
        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.CREATED_AT,
                ),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldSucceedAndResult()
        assertThat(scopeHistoryEntries).isEmpty()
    }

    @Test
    fun `retrieveHistory should aggregate scopes with a calendar-based aggrPeriodDuration`() = runTest {
        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, ngsiLdDateTime()) }
        scopeService.addHistoryEntry(
            beehiveTestCId,
            listOf("/A", "/B/C"),
            TemporalProperty.OBSERVED_AT,
            ngsiLdDateTime()
        ).shouldSucceed()

        val scopeHistoryEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(
                    timeproperty = TemporalProperty.OBSERVED_AT,
                    timerel = TemporalQuery.Timerel.BETWEEN,
                    timeAt = ngsiLdDateTime().minusYears(5),
                    endTimeAt = ngsiLdDateTime().plusYears(5),
                    aggrMethods = listOf(TemporalQuery.Aggregate.SUM),
                    aggrPeriodDuration = "P1Y"
                ),
                temporalRepresentation = TemporalRepresentation.AGGREGATED_VALUES,
                withAudit = false
            ),
            ngsiLdDateTime().minusYears(5)
        ).shouldSucceedAndResult()

        assertEquals(1, scopeHistoryEntries.size)
        val aggregateResult = (scopeHistoryEntries[0] as AggregatedScopeInstanceResult).values[0]
        assertEquals(2L, aggregateResult.value)
        assertEquals(aggregateResult.startDateTime.plusYears(1), aggregateResult.endDateTime)
    }
}
