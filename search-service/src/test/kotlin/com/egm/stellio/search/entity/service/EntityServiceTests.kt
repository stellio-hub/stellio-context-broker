package com.egm.stellio.search.entity.service

import arrow.core.left
import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.authorization.subject.USER_UUID
import com.egm.stellio.search.common.util.deserializeAsMap
import com.egm.stellio.search.common.util.execute
import com.egm.stellio.search.entity.model.Attribute
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.search.entity.model.OperationStatus
import com.egm.stellio.search.entity.model.SucceededAttributeOperationResult
import com.egm.stellio.search.entity.web.BatchEntityError
import com.egm.stellio.search.scope.ScopeService
import com.egm.stellio.search.support.EMPTY_JSON_PAYLOAD
import com.egm.stellio.search.support.WithKafkaContainer
import com.egm.stellio.search.support.WithTimescaleContainer
import com.egm.stellio.search.support.buildDefaultTestTemporalQuery
import com.egm.stellio.search.support.gimmeSucceededAttributeOperationResult
import com.egm.stellio.search.temporal.model.AttributeInstance.TemporalProperty
import com.egm.stellio.search.temporal.model.TemporalEntitiesQueryFromGet
import com.egm.stellio.search.temporal.util.TemporalRepresentation
import com.egm.stellio.shared.WithMockCustomUser
import com.egm.stellio.shared.model.AccessDeniedException
import com.egm.stellio.shared.model.AlreadyExistsException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.CompactedAttributeInstances
import com.egm.stellio.shared.model.JSONLD_ID_KW
import com.egm.stellio.shared.model.JSONLD_TYPE_KW
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.model.NGSILD_DATASET_ID_IRI
import com.egm.stellio.shared.model.NGSILD_DEFAULT_VOCAB
import com.egm.stellio.shared.model.NGSILD_DELETED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_MODIFIED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_NULL
import com.egm.stellio.shared.model.NGSILD_PROPERTY_TYPE
import com.egm.stellio.shared.model.NGSILD_PROPERTY_VALUE
import com.egm.stellio.shared.model.NGSILD_SCOPE_IRI
import com.egm.stellio.shared.model.NGSILD_TITLE_TERM
import com.egm.stellio.shared.model.NGSILD_VALUE_TERM
import com.egm.stellio.shared.model.NgsiLdAttribute
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.model.getDatasetId
import com.egm.stellio.shared.queryparameter.PaginationQuery
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXT
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.INCOMING_IRI
import com.egm.stellio.shared.util.INCOMING_TERM
import com.egm.stellio.shared.util.JsonLdUtils.compactEntity
import com.egm.stellio.shared.util.JsonLdUtils.expandAttribute
import com.egm.stellio.shared.util.JsonLdUtils.expandAttributes
import com.egm.stellio.shared.util.JsonUtils.deserializeExpandedPayload
import com.egm.stellio.shared.util.NAME_IRI
import com.egm.stellio.shared.util.NAME_TERM
import com.egm.stellio.shared.util.OUTGOING_IRI
import com.egm.stellio.shared.util.loadAndExpandDeletedEntity
import com.egm.stellio.shared.util.loadAndPrepareSampleData
import com.egm.stellio.shared.util.loadMinimalEntity
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.ngsiLdDateTime
import com.egm.stellio.shared.util.sampleDataToNgsiLdEntity
import com.egm.stellio.shared.util.shouldFail
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.shouldSucceedWith
import com.egm.stellio.shared.util.toNgsiLdFormat
import com.egm.stellio.shared.util.toUri
import com.ninjasquad.springmockk.MockkBean
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate
import org.springframework.data.r2dbc.core.delete
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.ActiveProfiles
import java.net.URI
import java.time.ZonedDateTime
import kotlin.time.Duration.Companion.milliseconds

@SpringBootTest
@ActiveProfiles("test")
class EntityServiceTests : WithTimescaleContainer, WithKafkaContainer() {
    @Autowired
    private lateinit var entityService: EntityService

    @Autowired
    private lateinit var entityQueryService: EntityQueryService

    @Autowired
    private lateinit var scopeService: ScopeService

    @MockkBean
    private lateinit var entityAttributeService: EntityAttributeService

    @MockkBean(relaxed = true)
    private lateinit var entityEventService: EntityEventService

    @MockkBean
    private lateinit var authorizationService: AuthorizationService

    @Autowired
    private lateinit var r2dbcEntityTemplate: R2dbcEntityTemplate

    @Autowired
    private lateinit var databaseClient: DatabaseClient

    private val entity01Uri = "urn:ngsi-ld:Entity:01".toUri()
    private val beehiveTestCId = "urn:ngsi-ld:BeeHive:TESTC".toUri()
    private val now = ngsiLdDateTime()

    // simulates an entity that was created with a valid (future) expiresAt and has since expired,
    // bypassing the future-only validation enforced by NgsiLdEntity.create()
    private suspend fun expireEntity(entityId: URI, expiresAt: ZonedDateTime) {
        databaseClient.sql("UPDATE entity_payload SET expires_at = :expires_at WHERE entity_id = :entity_id")
            .bind("entity_id", entityId)
            .bind("expires_at", expiresAt)
            .execute()
    }

    @AfterEach
    fun clearEntityPayloadTable() {
        r2dbcEntityTemplate.delete<Entity>().from("entity_payload").all().block()
    }

    @Test
    fun `createEntityPayload should create an entity payload from string if none existed yet`() = runTest {
        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map {
                entityService.createEntityPayload(
                    it.second,
                    it.first,
                    now
                ).shouldSucceed()
            }
    }

    @Test
    fun `createEntityPayload should create an entity payload from an NGSI-LD Entity if none existed yet`() = runTest {
        val (jsonLdEntity, ngsiLdEntity) = loadSampleData().sampleDataToNgsiLdEntity().shouldSucceedAndResult()
        entityService.createEntityPayload(ngsiLdEntity, jsonLdEntity, now)
            .shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertNotNull(it.createdAt)
                assertNotNull(it.modifiedAt)
                assertEquals(it.createdAt, it.modifiedAt)
            }
    }

    @Test
    @WithMockCustomUser(sub = USER_UUID, name = "Mock User")
    fun `createEntity should only create an entity payload for a minimal entity`() = runTest {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { entityEventService.publishEntityCreateEvent(any(), any()) } returns Unit
        coEvery {
            entityAttributeService.createAttributes(any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()

        val (expandedEntity, ngsiLdEntity) =
            loadAndPrepareSampleData("beehive_minimal.jsonld").shouldSucceedAndResult()

        entityService.createEntity(
            ngsiLdEntity,
            expandedEntity
        ).shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertEquals(beehiveTestCId, it.entityId)
                assertEquals(listOf(BEEHIVE_IRI), it.types)
            }

        coVerify {
            authorizationService.userCanCreateEntities()
            entityAttributeService.createAttributes(
                any(),
                any(),
                emptyList(),
                any()
            )
            entityEventService.publishEntityCreateEvent(
                eq(USER_UUID),
                any()
            )
            authorizationService.createEntityOwnerRight(beehiveTestCId)
        }
    }

    @Test
    fun `createEntity should not create an entity when one already exists`() = runTest {
        val (jsonLdEntity, ngsiLdEntity) =
            loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI)).sampleDataToNgsiLdEntity().shouldSucceedAndResult()
        entityService.createEntityPayload(
            ngsiLdEntity,
            jsonLdEntity,
            now,
        )

        entityService.createEntity(
            ngsiLdEntity,
            jsonLdEntity
        ).shouldFail { assertInstanceOf(AlreadyExistsException::class.java, it) }
    }

    @Test
    fun `createEntity should return errors found when creating attributes`() = runTest {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery {
            entityAttributeService.createAttributes(any(), any(), any(), any())
        } returns BadRequestDataException("").left()
        val (jsonLdEntity, ngsiLdEntity) = """
            {
                "id": "urn:ngsi-ld:Entity:01",
                "type": "BeeHive",
                "nullProp": {
                    "type": "Property",
                    "value": "urn:ngsi-ld:null"
                },
                "@context": "$APIC_COMPOUND_CONTEXT"
            }
        """.trimIndent().sampleDataToNgsiLdEntity().shouldSucceedAndResult()

        entityService.createEntity(
            ngsiLdEntity,
            jsonLdEntity
        ).shouldFail { assertInstanceOf(BadRequestDataException::class.java, it) }

        entityQueryService.retrieve(entity01Uri, excludeDeleted = false).shouldFail {
            assertInstanceOf(ResourceNotFoundException::class.java, it)
        }
    }

    @Test
    fun `createEntity should allow creating an entity over a deleted one if authorized`() = runTest {
        coEvery {
            entityAttributeService.deleteAttributes(any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery { authorizationService.userCanAdminEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.createAttributes(any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()

        val (expandedEntity, ngsiLdEntity) =
            loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
                .sampleDataToNgsiLdEntity()
                .shouldSucceedAndResult()

        entityService.createEntityPayload(
            ngsiLdEntity,
            expandedEntity,
            now
        )

        entityService.deleteEntityPayload(entity01Uri, ngsiLdDateTime(), loadAndExpandDeletedEntity(entity01Uri))
            .shouldSucceedWith {
                assertEquals(entity01Uri, it.entityId)
                assertNotNull(it.payload)
            }

        entityService.createEntity(ngsiLdEntity, expandedEntity)
            .shouldSucceed()
    }

    @Test
    fun `createEntity should not allow creating an entity over a deleted one if not authorized`() = runTest {
        coEvery {
            entityAttributeService.deleteAttributes(any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery {
            authorizationService.userCanAdminEntity(any())
        } returns AccessDeniedException("Unauthorized").left()

        val (expandedEntity, ngsiLdEntity) =
            loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
                .sampleDataToNgsiLdEntity()
                .shouldSucceedAndResult()

        entityService.createEntityPayload(
            ngsiLdEntity,
            expandedEntity,
            now
        )

        entityService.deleteEntityPayload(entity01Uri, ngsiLdDateTime(), loadAndExpandDeletedEntity(entity01Uri))
            .shouldSucceedWith {
                assertEquals(entity01Uri, it.entityId)
                assertNotNull(it.payload)
            }

        entityService.createEntity(ngsiLdEntity, expandedEntity)
            .shouldFail { assertInstanceOf(AccessDeniedException::class.java, it) }
    }

    @Test
    fun `deleteEntityPayload should create the deleted representation when deleting an entity`() = runTest {
        val (expandedEntity, ngsiLdEntity) =
            loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
                .sampleDataToNgsiLdEntity()
                .shouldSucceedAndResult()

        entityService.createEntityPayload(
            ngsiLdEntity,
            expandedEntity,
            now
        ).shouldSucceed()

        entityService.deleteEntityPayload(entity01Uri, ngsiLdDateTime(), loadAndExpandDeletedEntity(entity01Uri))
            .shouldSucceed()

        entityQueryService.retrieve(entity01Uri, false)
            .shouldSucceedWith { entity ->
                val payload = entity.payload.deserializeAsMap()
                assertThat(payload)
                    .hasSize(2)
                    .containsKeys(JSONLD_ID_KW, NGSILD_DELETED_AT_IRI)
            }
    }

    @Test
    fun `mergeEntity should merge an entity`() = runTest {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.createAttributes(any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery {
            entityAttributeService.mergeAttributes(any(), any(), any(), any(), any())
        } returns listOf(
            SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.CREATED, emptyMap()),
        ).right()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()

        val (expandedEntity, ngsiLdEntity) =
            loadAndPrepareSampleData("beehive_minimal.jsonld").shouldSucceedAndResult()

        entityService.createEntity(
            ngsiLdEntity,
            expandedEntity
        ).shouldSucceed()

        val (jsonLdEntity, _) = loadSampleData().sampleDataToNgsiLdEntity().shouldSucceedAndResult()

        entityService.mergeEntity(
            beehiveTestCId,
            jsonLdEntity.getModifiableMembers(),
            now
        ).shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertTrue(it.modifiedAt > it.createdAt)
            }

        coVerify {
            authorizationService.userCanCreateEntities()
            authorizationService.userCanUpdateEntity(beehiveTestCId)
            entityAttributeService.createAttributes(
                any(),
                any(),
                emptyList(),
                any()
            )
            entityAttributeService.mergeAttributes(
                eq(beehiveTestCId),
                any(),
                any(),
                any(),
                any()
            )
            authorizationService.createEntityOwnerRight(beehiveTestCId)
        }
    }

    @Test
    fun `mergeEntity should merge an entity with new types`() = runTest {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.createAttributes(any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery {
            entityAttributeService.mergeAttributes(any(), any(), any(), any(), any())
        } returns listOf(
            SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.CREATED, emptyMap())
        ).right()
        coEvery { entityAttributeService.getAllForEntity(any()) } returns emptyList()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()

        val (expandedEntity, ngsiLdEntity) =
            loadAndPrepareSampleData("beehive_minimal.jsonld").shouldSucceedAndResult()

        entityService.createEntity(
            ngsiLdEntity,
            expandedEntity
        ).shouldSucceed()

        val expandedAttributes = expandAttributes(
            loadSampleData("fragments/beehive_merge_entity_multiple_types.jsonld"),
            APIC_COMPOUND_CONTEXTS
        )

        entityService.mergeEntity(
            beehiveTestCId,
            expandedAttributes,
            now
        ).shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertTrue(it.types.containsAll(setOf(BEEHIVE_IRI, NGSILD_DEFAULT_VOCAB + "Distribution")))
            }
    }

    @Test
    fun `mergeEntity should merge an entity with new types and scopes`() = runTest {
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.createAttributes(any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery {
            entityAttributeService.mergeAttributes(any(), any(), any(), any(), any())
        } returns listOf(
            SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.CREATED, emptyMap())
        ).right()
        coEvery { entityAttributeService.getAllForEntity(any()) } returns emptyList()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()

        val (expandedEntity, ngsiLdEntity) =
            loadAndPrepareSampleData("beehive_minimal.jsonld").shouldSucceedAndResult()

        entityService.createEntity(
            ngsiLdEntity,
            expandedEntity
        ).shouldSucceed()

        val expandedAttributes = expandAttributes(
            loadSampleData("fragments/beehive_merge_entity_multiple_types_and_scopes.jsonld"),
            APIC_COMPOUND_CONTEXTS
        )

        entityService.mergeEntity(
            beehiveTestCId,
            expandedAttributes,
            now
        ).shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertTrue(it.types.containsAll(setOf(BEEHIVE_IRI, NGSILD_DEFAULT_VOCAB + "Distribution")))
                assertTrue(it.scopes?.containsAll(setOf("/Nantes/BottiereChenaie", "/Agri/Beekeeping")) ?: false)
            }
    }

    @Test
    fun `replaceEntityPayload should replace an entity payload if entity previously existed`() = runTest {
        val (jsonLdEntity, ngsiLdEntity) = loadSampleData().sampleDataToNgsiLdEntity().shouldSucceedAndResult()
        entityService.createEntityPayload(ngsiLdEntity, jsonLdEntity, now).shouldSucceed()

        entityService.replaceEntityPayload(ngsiLdEntity, jsonLdEntity, now).shouldSucceed()
    }

    @Test
    fun `replaceEntity should replace an entity`() = runTest {
        // called when creating the initial entity
        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery {
            entityAttributeService.createAttributes(any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()
        // called when replacing the initial entity
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.appendAttributes(any(), any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery {
            entityAttributeService.deleteAttribute(any(), any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()

        val (expandedEntity, ngsiLdEntity) =
            loadAndPrepareSampleData("beehive_for_replacement.jsonld").shouldSucceedAndResult()

        entityService.createEntity(
            ngsiLdEntity,
            expandedEntity
        ).shouldSucceed()

        val (newExpandedEntity, newNgsiLdEntity) =
            loadAndPrepareSampleData("beehive_replacement.jsonld").shouldSucceedAndResult()

        entityService.replaceEntity(
            beehiveTestCId,
            newNgsiLdEntity,
            newExpandedEntity
        ).shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertTrue(it.modifiedAt > it.createdAt)
                val compactedEntity = compactEntity(it.toExpandedEntity(), APIC_COMPOUND_CONTEXTS)
                assertThat(compactedEntity)
                    .hasSize(7)
                    .containsKey(NGSILD_TITLE_TERM)
                    .doesNotContainKey(NAME_TERM)
                val incomingProperty = compactedEntity[INCOMING_TERM] as CompactedAttributeInstances
                assertThat(incomingProperty)
                    .hasSize(2)
                    .allMatch {
                        it[NGSILD_VALUE_TERM] == 5678
                    }
            }

        coVerify {
            authorizationService.userCanUpdateEntity(beehiveTestCId)
            entityAttributeService.deleteAttribute(beehiveTestCId, NAME_IRI, null, false, any())
            entityAttributeService.appendAttributes(
                beehiveTestCId,
                any(),
                any(),
                false,
                any()
            )
        }
    }

    @Test
    fun `replaceAttribute should replace an attribute`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery { entityAttributeService.getAllForEntity(any()) } returns emptyList()
        coEvery {
            entityAttributeService.replaceAttribute(any(), any(), any(), any())
        } returns SucceededAttributeOperationResult(
            attributeName = INCOMING_IRI,
            operationStatus = OperationStatus.UPDATED,
            newExpandedValue = emptyMap()
        ).right()

        val (jsonLdEntity, ngsiLdEntity) = loadSampleData().sampleDataToNgsiLdEntity().shouldSucceedAndResult()
        entityService.createEntityPayload(ngsiLdEntity, jsonLdEntity, now).shouldSucceed()

        val expandedAttribute = expandAttribute(
            loadSampleData("fragments/beehive_new_incoming_property.json"),
            APIC_COMPOUND_CONTEXTS
        )

        entityService.replaceAttribute(beehiveTestCId, expandedAttribute)
            .shouldSucceedWith {
                it.updated.size == 1 &&
                    it.notUpdated.isEmpty() &&
                    it.updated[0] == INCOMING_IRI
            }
    }

    @Test
    fun `replaceAttribute should raise a BadRequestData error when the target attribute is scope`() = runTest {
        val expandedAttribute = expandAttribute("""{ "scope": ["/A"] }""", APIC_COMPOUND_CONTEXTS)

        entityService.replaceAttribute(beehiveTestCId, expandedAttribute).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
        }
    }

    @Test
    fun `partialUpdateAttribute should raise a BadRequestData error when the target attribute is scope`() = runTest {
        val expandedAttribute = expandAttribute("""{ "scope": ["/A"] }""", APIC_COMPOUND_CONTEXTS)

        entityService.partialUpdateAttribute(beehiveTestCId, expandedAttribute).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
        }
    }

    @Test
    fun `updateAttributes should update the modifiedAt member when entity exists`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.updateAttributes(any(), any(), any(), any())
        } returns listOf(
            SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.UPDATED, emptyMap())
        ).right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val expandedAttributes = expandAttributes(
            """{ "$INCOMING_TERM": { "type": "Property", "value": 10 } }""",
            APIC_COMPOUND_CONTEXTS
        )

        entityService.updateAttributes(entity01Uri, expandedAttributes).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity -> assertModifiedAtWasBumpedInPayload(entity, now) }
    }

    @Test
    fun `partialUpdateAttribute should update the modifiedAt member when entity exists`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.partialUpdateAttribute(any(), any(), any())
        } returns SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.UPDATED, emptyMap()).right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val expandedAttribute = expandAttribute(
            """{ "$INCOMING_TERM": { "type": "Property", "value": 10 } }""",
            APIC_COMPOUND_CONTEXTS
        )

        entityService.partialUpdateAttribute(entity01Uri, expandedAttribute).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity -> assertModifiedAtWasBumpedInPayload(entity, now) }
    }

    @Test
    fun `deleteAttribute should update the modifiedAt member when an attribute is deleted`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any())
        } returns Unit.right()
        coEvery {
            entityAttributeService.deleteAttribute(any(), any(), any(), any(), any())
        } returns listOf(
            SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.DELETED, emptyMap())
        ).right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        entityService.deleteAttribute(entity01Uri, INCOMING_IRI, null).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity -> assertModifiedAtWasBumpedInPayload(entity, now) }
    }

    @Test
    fun `deleteAttribute should publish a single event when all the instances of an attribute are deleted`() =
        runTest {
            coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
            coEvery {
                entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any())
            } returns Unit.right()
            coEvery {
                entityAttributeService.deleteAttribute(any(), any(), any(), any(), any())
            } returns listOf(null, "urn:ngsi-ld:Dataset:01".toUri()).map {
                SucceededAttributeOperationResult(INCOMING_IRI, it, OperationStatus.DELETED, emptyMap())
            }.right()

            loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
                .sampleDataToNgsiLdEntity()
                .map { entityService.createEntityPayload(it.second, it.first, now) }

            entityService.deleteAttribute(entity01Uri, INCOMING_IRI, null, deleteAll = true).shouldSucceed()

            coVerify(exactly = 1) {
                entityEventService.publishAttributeDeleteAllEvent(any(), any(), any(), match { it.size == 2 })
            }
            coVerify(exactly = 0) { entityEventService.publishAttributeDeleteEvent(any(), any(), any(), any()) }
        }

    @Test
    fun `permanentlyDeleteAttribute should update the modifiedAt member when a single instance is deleted`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
        } returns Unit.right()
        coEvery {
            entityAttributeService.permanentlyDeleteAttribute(any(), any(), any(), false)
        } returns Unit.right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        entityService.permanentlyDeleteAttribute(entity01Uri, INCOMING_IRI, null, deleteAll = false).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity -> assertModifiedAtWasBumpedInPayload(entity, now) }
    }

    @Test
    fun `permanentlyDeleteAttribute should update the modifiedAt member when all instances are deleted`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
        } returns Unit.right()
        coEvery {
            entityAttributeService.permanentlyDeleteAttribute(any(), any(), any(), true)
        } returns Unit.right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        entityService.permanentlyDeleteAttribute(entity01Uri, INCOMING_IRI, null, deleteAll = true).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity -> assertModifiedAtWasBumpedInPayload(entity, now) }
    }

    private fun assertModifiedAtWasBumpedInPayload(entity: Entity, before: ZonedDateTime) {
        assertTrue(entity.modifiedAt > before)
        val modifiedAtMember =
            (entity.toExpandedEntity().members[NGSILD_MODIFIED_AT_IRI] as List<*>).first() as Map<*, *>
        assertEquals(entity.modifiedAt.toNgsiLdFormat(), modifiedAtMember[JSONLD_VALUE_KW])
    }

    @Test
    fun `updateTypes should add a type to an entity`() = runTest {
        val entityPayload = loadSampleData("beehive.jsonld")
        entityPayload.sampleDataToNgsiLdEntity().map {
            entityService.createEntityPayload(
                it.second,
                it.first,
                now
            )
        }

        entityService.updateTypes(beehiveTestCId, listOf(BEEHIVE_IRI, APIARY_IRI), ngsiLdDateTime())
            .shouldSucceedWith {
                assertInstanceOf(SucceededAttributeOperationResult::class.java, it)
                assertEquals(JSONLD_TYPE_KW, it.attributeName)
                assertEquals(OperationStatus.CREATED, it.operationStatus)
            }

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertEquals(listOf(BEEHIVE_IRI, APIARY_IRI), it.types)
                assertEquals(
                    listOf(BEEHIVE_IRI, APIARY_IRI),
                    it.payload.asString().deserializeExpandedPayload()[JSONLD_TYPE_KW]
                )
            }
    }

    @Test
    fun `updateTypes should add a type even if existing types are not in the list to add`() = runTest {
        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map {
                entityService.createEntityPayload(
                    it.second,
                    it.first,
                    now
                )
            }
        entityService.updateTypes(entity01Uri, listOf(APIARY_IRI), ngsiLdDateTime())
            .shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith {
                assertEquals(listOf(BEEHIVE_IRI, APIARY_IRI), it.types)
                assertEquals(
                    listOf(BEEHIVE_IRI, APIARY_IRI),
                    it.payload.asString().deserializeExpandedPayload()[JSONLD_TYPE_KW]
                )
            }
    }

    @Test
    fun `updateTypes should not duplicate a type value repeated within the same list to add`() = runTest {
        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map {
                entityService.createEntityPayload(
                    it.second,
                    it.first,
                    now
                )
            }
        entityService.updateTypes(entity01Uri, listOf(APIARY_IRI, APIARY_IRI), ngsiLdDateTime())
            .shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith {
                assertEquals(listOf(BEEHIVE_IRI, APIARY_IRI), it.types)
                assertEquals(
                    listOf(BEEHIVE_IRI, APIARY_IRI),
                    it.payload.asString().deserializeExpandedPayload()[JSONLD_TYPE_KW]
                )
            }
    }

    @Test
    fun `deleteAttribute should remove the scopes from an entity`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.addOrReplaceAttribute(any(), any(), any(), any(), any(), any())
        } returns gimmeSucceededAttributeOperationResult().right()
        coEvery {
            entityAttributeService.getAllForEntity(any())
        } returns emptyList()

        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map {
                entityService.createEntityPayload(
                    it.second,
                    it.first,
                    now
                )
            }

        entityService.deleteAttribute(beehiveTestCId, NGSILD_SCOPE_IRI, null)
            .shouldSucceed()

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith {
                assertNull(it.scopes)
            }
    }

    @Test
    fun `deleteEntity should record the deleted scope as the NGSI-LD Null`() = runTest {
        coEvery { authorizationService.userCanAdminEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.deleteAttributes(any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()

        loadSampleData("beehive_with_scope.jsonld")
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        entityService.deleteEntity(beehiveTestCId).shouldSucceed()

        val deletedScopeEntries = scopeService.retrieveHistory(
            listOf(beehiveTestCId),
            TemporalEntitiesQueryFromGet(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 100, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                temporalQuery = buildDefaultTestTemporalQuery(timeproperty = TemporalProperty.DELETED_AT),
                temporalRepresentation = TemporalRepresentation.NORMALIZED,
                withAudit = false
            )
        ).shouldSucceedAndResult()
        assertThat(deletedScopeEntries).singleElement()
            .extracting("scopes").isEqualTo(listOf(NGSILD_NULL))
    }

    @Test
    fun `permanentlyDeleteEntity should permanently delete an entity`() = runTest {
        coEvery { authorizationService.userCanAdminEntity(any()) } returns Unit.right()
        coEvery { entityAttributeService.permanentlyDeleteAttributes(any()) } returns Unit.right()
        coEvery { authorizationService.removeRightsOnEntity(any()) } returns Unit.right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map {
                entityService.createEntityPayload(
                    it.second,
                    it.first,
                    now
                )
            }

        entityService.permanentlyDeleteEntity(entity01Uri).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldFail {
                assertInstanceOf(ResourceNotFoundException::class.java, it)
            }
    }

    @Test
    fun `permanentlyDeleteAttribute should permanently delete an attribute`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
        } returns Unit.right()
        coEvery { entityAttributeService.permanentlyDeleteAttribute(any(), any(), any(), any()) } returns Unit.right()

        loadAndPrepareSampleData("beehive.jsonld")
            .map {
                entityService.createEntityPayload(
                    it.second,
                    it.first,
                    now
                )
            }

        entityService.permanentlyDeleteAttribute(beehiveTestCId, INCOMING_IRI, null).shouldSucceed()

        coVerify {
            entityAttributeService.checkEntityAndAttributeExistence(
                beehiveTestCId,
                INCOMING_IRI,
                null,
                anyAttributeInstance = false,
                excludeDeleted = false
            )
            entityAttributeService.permanentlyDeleteAttribute(beehiveTestCId, INCOMING_IRI, null, false)
        }

        entityQueryService.retrieve(beehiveTestCId)
            .shouldSucceedWith { entity ->
                assertFalse(entity.toExpandedEntity().members.containsKey(INCOMING_IRI))
            }
    }

    @Test
    fun `permanentlyDeleteAttribute should return a ResourceNotFound error for an unknown attribute`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
        } returns ResourceNotFoundException("Entity does not exist").left()

        loadAndPrepareSampleData("beehive.jsonld")
            .map {
                entityService.createEntityPayload(
                    it.second,
                    it.first,
                    now
                )
            }

        entityService.permanentlyDeleteAttribute(beehiveTestCId, OUTGOING_IRI, null).shouldFail {
            assertInstanceOf(ResourceNotFoundException::class.java, it)
        }

        coVerify {
            entityAttributeService.checkEntityAndAttributeExistence(
                beehiveTestCId,
                OUTGOING_IRI,
                null,
                anyAttributeInstance = false,
                excludeDeleted = false
            )
        }
        coVerify(exactly = 0) {
            entityAttributeService.permanentlyDeleteAttribute(beehiveTestCId, OUTGOING_IRI, null, false)
            entityAttributeService.getAllForEntity(beehiveTestCId)
        }
    }

    @Test
    fun `permanentlyDeleteAttribute should return a ResourceNotFound error when the entity no longer exists`() =
        runTest {
            coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
            coEvery {
                entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
            } returns Unit.right()
            coEvery {
                entityAttributeService.permanentlyDeleteAttribute(any(), any(), any(), any())
            } returns Unit.right()

            entityService.permanentlyDeleteAttribute(entity01Uri, INCOMING_IRI, null, deleteAll = true).shouldFail {
                assertInstanceOf(ResourceNotFoundException::class.java, it)
            }
        }

    @Test
    fun `upsertAttributes should return a ResourceNotFound error when the entity no longer exists`() = runTest {
        coEvery {
            entityAttributeService.upsertAttributes(any(), any(), any(), any())
        } returns SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.CREATED, emptyMap()).right()

        val expandedAttributes = expandAttributes(
            """{ "$INCOMING_TERM": { "type": "Property", "value": 10 } }""",
            APIC_COMPOUND_CONTEXTS
        )

        entityService.upsertAttributes(entity01Uri, expandedAttributes).shouldFail {
            assertInstanceOf(ResourceNotFoundException::class.java, it)
        }
    }

    @Test
    fun `upsertAttributes should not change modifiedAt when only history entries were added`() = runTest {
        coEvery {
            entityAttributeService.upsertAttributes(any(), any(), any(), any())
        } returns null.right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val expandedAttributes = expandAttributes(
            """{ "$INCOMING_TERM": { "type": "Property", "value": 10, "observedAt": "$now" } }""",
            APIC_COMPOUND_CONTEXTS
        )

        entityService.upsertAttributes(entity01Uri, expandedAttributes).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity -> assertEquals(now, entity.modifiedAt) }
    }

    @Test
    fun `mergeAttribute should return an error when the entity does not exist`() = runTest {
        entityService.mergeAttribute(
            entity01Uri,
            INCOMING_IRI,
            mapOf(JSONLD_TYPE_KW to listOf("https://uri.etsi.org/ngsi-ld/Property")),
            now
        ).shouldFail {
            assertInstanceOf(ResourceNotFoundException::class.java, it)
        }

        coVerify(exactly = 0) {
            entityAttributeService.mergeAttributes(any(), any(), any(), any(), any())
        }
    }

    @Test
    fun `mergeAttribute should merge the attribute and update the modifiedAt member when entity exists`() = runTest {
        coEvery {
            entityAttributeService.mergeAttributes(any(), any(), any(), any(), any())
        } returns listOf(
            SucceededAttributeOperationResult(INCOMING_IRI, null, OperationStatus.UPDATED, emptyMap())
        ).right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val expandedAttributes = expandAttributes(
            loadSampleData("fragments/beehive_mergeAttribute.json"),
            APIC_COMPOUND_CONTEXTS
        )

        entityService.mergeAttribute(
            entity01Uri,
            INCOMING_IRI,
            expandedAttributes[INCOMING_IRI]!![0],
            now
        ).shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity ->
                assertTrue(entity.modifiedAt > now)
                val modifiedAtMember =
                    (entity.toExpandedEntity().members[NGSILD_MODIFIED_AT_IRI] as List<*>).first() as Map<*, *>
                assertEquals(entity.modifiedAt.toNgsiLdFormat(), modifiedAtMember[JSONLD_VALUE_KW])
            }

        coVerify {
            entityAttributeService.mergeAttributes(
                eq(entity01Uri),
                any(),
                any(),
                any(),
                eq(now)
            )
        }
    }

    // Not using runTest here: this test needs two mergeAttribute() calls to genuinely race against each
    // other at the DB level, which requires real wall-clock concurrency rather than runTest's virtual-time
    // coroutine scheduling.
    @Test
    fun `mergeAttribute should keep both instances when updated concurrently at two datasetIds`() = runBlocking {
        val datasetIdX = "urn:ngsi-ld:Dataset:X".toUri()
        val datasetIdY = "urn:ngsi-ld:Dataset:Y".toUri()

        // force both concurrent mergeAttribute() calls to be in-flight at the same time, so they
        // genuinely race for the entity_payload row lock in applyAttributeOperationsToPayload
        listOf(datasetIdX, datasetIdY).forEach { datasetId ->
            coEvery {
                entityAttributeService.mergeAttributes(
                    entity01Uri,
                    match<List<NgsiLdAttribute>> {
                        it.first().getAttributeInstances().first().datasetId == datasetId
                    },
                    any(),
                    any(),
                    any()
                )
            } coAnswers {
                delay(300.milliseconds)
                listOf(
                    SucceededAttributeOperationResult(
                        INCOMING_IRI,
                        datasetId,
                        OperationStatus.UPDATED,
                        mapOf(
                            JSONLD_TYPE_KW to listOf(NGSILD_PROPERTY_TYPE.uri),
                            NGSILD_PROPERTY_VALUE to listOf(datasetId.toString()),
                            NGSILD_DATASET_ID_IRI to listOf(mapOf(JSONLD_ID_KW to datasetId.toString()))
                        )
                    )
                ).right()
            }
        }

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val fragmentX = expandAttributes(incomingFragmentWithDatasetId(datasetIdX), APIC_COMPOUND_CONTEXTS)
            .getValue(INCOMING_IRI)[0]
        val fragmentY = expandAttributes(incomingFragmentWithDatasetId(datasetIdY), APIC_COMPOUND_CONTEXTS)
            .getValue(INCOMING_IRI)[0]

        val jobX = async { entityService.mergeAttribute(entity01Uri, INCOMING_IRI, fragmentX, now) }
        val jobY = async { entityService.mergeAttribute(entity01Uri, INCOMING_IRI, fragmentY, now) }
        awaitAll(jobX, jobY).forEach { it.shouldSucceed() }

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity ->
                val incomingInstances = entity.toExpandedEntity().members.getValue(INCOMING_IRI) as List<*>
                assertEquals(2, incomingInstances.size)
                val datasetIds = incomingInstances.map {
                    (it as Map<String, List<Any>>).getDatasetId()
                }.toSet()
                assertEquals(setOf(datasetIdX, datasetIdY), datasetIds)
            }
    }

    private fun incomingFragmentWithDatasetId(datasetId: URI): String =
        """
        {
            "incoming": {
                "type": "Property",
                "value": "$datasetId",
                "datasetId": "$datasetId"
            }
        }
        """.trimIndent()

    @Test
    fun `updateTypes should not duplicate a type when concurrent requests add the same type`() = runBlocking {
        val newType = "https://uri.etsi.org/ngsi-ld/default-context/AnotherType"

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        (1..12)
            .map { async(Dispatchers.Default) { entityService.updateTypes(entity01Uri, listOf(newType), now) } }
            .awaitAll()
            .forEach { it.shouldSucceed() }

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity ->
                assertEquals(listOf(BEEHIVE_IRI, newType), entity.types)
                assertEquals(
                    listOf(BEEHIVE_IRI, newType),
                    entity.toExpandedEntity().members[JSONLD_TYPE_KW]
                )
            }
    }

    // Not using runTest here: this test needs updateTypes() and mergeAttribute() to genuinely race
    // against each other at the DB level, which requires real wall-clock concurrency rather than
    // runTest's virtual-time scheduling.
    @Test
    fun `updateTypes should not lose a concurrent attribute update racing on the same entity`() = runBlocking {
        val newType = "https://uri.etsi.org/ngsi-ld/default-context/AnotherType"

        coEvery {
            entityAttributeService.mergeAttributes(any(), any(), any(), any(), any())
        } coAnswers {
            // force this call to still be in-flight while updateTypes races against it, so both
            // compete for the entity_payload row lock
            delay(300.milliseconds)
            listOf(
                SucceededAttributeOperationResult(
                    INCOMING_IRI,
                    null,
                    OperationStatus.UPDATED,
                    mapOf(
                        JSONLD_TYPE_KW to listOf(NGSILD_PROPERTY_TYPE.uri),
                        NGSILD_PROPERTY_VALUE to listOf("some value")
                    )
                )
            ).right()
        }

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val fragment = expandAttributes(
            loadSampleData("fragments/beehive_mergeAttribute.json"),
            APIC_COMPOUND_CONTEXTS
        ).getValue(INCOMING_IRI)[0]

        val mergeJob = async { entityService.mergeAttribute(entity01Uri, INCOMING_IRI, fragment, now) }
        val typeJob = async { entityService.updateTypes(entity01Uri, listOf(BEEHIVE_IRI, newType), now) }
        mergeJob.await().shouldSucceed()
        typeJob.await().shouldSucceed()

        entityQueryService.retrieve(entity01Uri)
            .shouldSucceedWith { entity ->
                assertTrue(entity.types.containsAll(setOf(BEEHIVE_IRI, newType)))
                val members = entity.toExpandedEntity().members
                assertTrue(members.containsKey(INCOMING_IRI))
                @Suppress("UNCHECKED_CAST")
                assertTrue((members[JSONLD_TYPE_KW] as List<String>).containsAll(setOf(BEEHIVE_IRI, newType)))
            }
    }

    private fun buildTypeQuery(typeIri: String) = EntitiesQueryFromGet(
        typeSelection = typeIri,
        paginationQuery = PaginationQuery(limit = 100, offset = 0),
        contexts = APIC_COMPOUND_CONTEXTS
    )

    @Test
    fun `purgeEntities should delete each entity matching the query`() = runTest {
        coEvery { authorizationService.getAccessRightWithClauseAndFilter(any()) } returns null
        coEvery { authorizationService.userCanAdminEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.deleteAttributes(any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery { authorizationService.removeRightsOnEntity(any()) } returns Unit.right()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val result = entityService.purgeEntities(buildTypeQuery(BEEHIVE_IRI)).shouldSucceedAndResult()

        assertTrue(result.errors.isEmpty())
        assertThat(result.success).hasSize(1).contains(entity01Uri)

        entityQueryService.retrieve(entity01Uri)
            .shouldFail { assertInstanceOf(ResourceNotFoundException::class.java, it) }
    }

    @Test
    fun `purgeExpiredEntitiesAndAttributes should delete an entity whose expiresAt is in the past`() = runTest {
        coEvery {
            entityAttributeService.deleteAttributes(any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery { entityAttributeService.getExpiredAttributes() } returns emptyList()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }
        expireEntity(entity01Uri, now.minusDays(1))

        assertThat(entityQueryService.getExpiredEntitiesIds()).contains(entity01Uri)

        val result = entityService.purgeExpiredEntitiesAndAttributes()

        assertTrue(result.errors.isEmpty())
        assertThat(result.success).hasSize(1).contains(entity01Uri)

        entityQueryService.retrieve(entity01Uri)
            .shouldFail { assertInstanceOf(ResourceNotFoundException::class.java, it) }

        coVerify(exactly = 1) { entityEventService.publishEntityDeleteEvent(any(), any(), any()) }
    }

    @Test
    fun `purgeExpiredEntitiesAndAttributes should not delete an entity whose expiresAt is in the future`() = runTest {
        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI), now.plusDays(1))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }
        coEvery { entityAttributeService.getExpiredAttributes() } returns emptyList()

        val result = entityService.purgeExpiredEntitiesAndAttributes()

        assertTrue(result.errors.isEmpty())
        assertTrue(result.success.isEmpty())
        entityQueryService.retrieve(entity01Uri).shouldSucceed()
    }

    @Test
    fun `purgeExpiredEntitiesAndAttributes should delete an attribute whose expiresAt is in the past`() = runTest {
        val expiredAttribute = Attribute(
            entityId = entity01Uri,
            attributeName = INCOMING_IRI,
            attributeValueType = Attribute.AttributeValueType.NUMBER,
            createdAt = now,
            expiresAt = now.minusDays(1),
            payload = EMPTY_JSON_PAYLOAD
        )
        coEvery { entityAttributeService.getExpiredAttributes() } returns listOf(expiredAttribute)
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
        } returns Unit.right()
        coEvery {
            entityAttributeService.deleteAttribute(any(), any(), any(), any(), any())
        } returns listOf(gimmeSucceededAttributeOperationResult()).right()
        coEvery { entityAttributeService.getAllForEntity(any()) } returns emptyList()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val result = entityService.purgeExpiredEntitiesAndAttributes()

        assertTrue(result.errors.isEmpty())
        assertThat(result.success).hasSize(1).contains(entity01Uri)
        coVerify(exactly = 1) { entityEventService.publishAttributeDeleteEvent(any(), any(), any(), any()) }
    }

    @Test
    fun `purgeExpiredEntitiesAndAttributes should return an empty result when nothing is expired`() = runTest {
        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }
        coEvery { entityAttributeService.getExpiredAttributes() } returns emptyList()

        val result = entityService.purgeExpiredEntitiesAndAttributes()

        assertTrue(result.errors.isEmpty())
        assertTrue(result.success.isEmpty())
    }

    @Test
    fun `purgeEntities in drop mode should delete only the specified attributes`() = runTest {
        coEvery { authorizationService.getAccessRightWithClauseAndFilter(any()) } returns null
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
        } returns Unit.right()
        coEvery {
            entityAttributeService.deleteAttribute(any(), any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery { entityAttributeService.getAllForEntity(any()) } returns emptyList()

        loadAndPrepareSampleData("beehive.jsonld")
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val result = entityService.purgeEntities(
            buildTypeQuery(BEEHIVE_IRI),
            drop = setOf(INCOMING_IRI)
        ).shouldSucceedAndResult()

        assertTrue(result.errors.isEmpty())
        assertThat(result.success).hasSize(1)

        coVerify {
            entityAttributeService.checkEntityAndAttributeExistence(
                beehiveTestCId,
                INCOMING_IRI,
                null,
                anyAttributeInstance = true,
                excludeDeleted = true
            )
            entityAttributeService.deleteAttribute(beehiveTestCId, INCOMING_IRI, null, true, any())
        }
    }

    @Test
    fun `purgeEntities in keep mode should delete all attributes except those in keep`() = runTest {
        coEvery { authorizationService.getAccessRightWithClauseAndFilter(any()) } returns null
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery {
            entityAttributeService.checkEntityAndAttributeExistence(any(), any(), any(), any(), any())
        } returns Unit.right()
        coEvery {
            entityAttributeService.deleteAttribute(any(), any(), any(), any(), any())
        } returns emptyList<SucceededAttributeOperationResult>().right()
        coEvery { entityAttributeService.getAllForEntity(any()) } returns emptyList()

        val mockAttribute = mockk<Attribute> {
            every { attributeName } returns INCOMING_IRI
        }
        coEvery { entityAttributeService.getAllForEntity(any(), excludeDeleted = true) } returns listOf(mockAttribute)

        loadAndPrepareSampleData("beehive.jsonld")
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        // keep = INCOMING_IRI, so OUTGOING_IRI should be deleted (if present); here we verify no delete for INCOMING
        val result = entityService.purgeEntities(
            buildTypeQuery(BEEHIVE_IRI),
            keep = setOf(INCOMING_IRI)
        ).shouldSucceedAndResult()

        // INCOMING_IRI is in keep, so it must NOT be deleted
        coVerify(exactly = 0) {
            entityAttributeService.checkEntityAndAttributeExistence(
                any(),
                INCOMING_IRI,
                any(),
                any(),
                any()
            )
        }

        assertTrue(result.errors.isEmpty())
    }

    @Test
    fun `purgeEntities should collect errors and successes when some operations fail`() = runTest {
        coEvery { authorizationService.getAccessRightWithClauseAndFilter(any()) } returns null
        coEvery { authorizationService.userCanAdminEntity(any()) } returns
            AccessDeniedException("User is not allowed to purge entity $entity01Uri").left()

        loadMinimalEntity(entity01Uri, setOf(BEEHIVE_IRI))
            .sampleDataToNgsiLdEntity()
            .map { entityService.createEntityPayload(it.second, it.first, now) }

        val result = entityService.purgeEntities(buildTypeQuery(BEEHIVE_IRI)).shouldSucceedAndResult()

        assertTrue(result.success.isEmpty())
        assertThat(result.errors).hasSize(1)
            .contains(BatchEntityError(entity01Uri, result.errors.first().error))
    }
}
