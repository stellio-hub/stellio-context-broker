package com.egm.stellio.search.temporal.service

import arrow.core.left
import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.entity.service.EntityQueryService
import com.egm.stellio.search.entity.service.EntityService
import com.egm.stellio.search.support.gimmeEntityPayload
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.util.INCOMING_IRI
import com.egm.stellio.shared.util.loadAndExpandSampleData
import com.egm.stellio.shared.util.ngsiLdDateTime
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.toUri
import com.ninjasquad.springmockk.MockkBean
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.coVerifyOrder
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.ActiveProfiles

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, classes = [TemporalService::class])
@ActiveProfiles("test")
@ExperimentalCoroutinesApi
class TemporalServiceTests {

    @Autowired
    private lateinit var temporalService: TemporalService

    @MockkBean
    private lateinit var entityQueryService: EntityQueryService

    @MockkBean
    private lateinit var entityService: EntityService

    @MockkBean
    private lateinit var attributeInstanceService: AttributeInstanceService

    @MockkBean
    private lateinit var authorizationService: AuthorizationService

    private val entityUri = "urn:ngsi-ld:BeeHive:TESTC".toUri()

    @Test
    fun `createOrUpdateTemporalEntity should create a temporal entity when it does not exist yet`() = runTest {
        coEvery {
            entityQueryService.retrieve(entityUri, false)
        } returns ResourceNotFoundException("Entity does not exist").left()
        coEvery { entityService.createEntity(any(), any()) } returns Unit.right()
        coEvery { entityService.upsertAttributes(any(), any()) } returns Unit.right()

        val expandedEntity = loadAndExpandSampleData("temporal/beehive_create_temporal_entity.jsonld")

        temporalService.createOrUpdateTemporalEntity(entityUri, expandedEntity).shouldSucceed()
    }

    @Test
    fun `createOrUpdateTemporalEntity should create a temporal entity when it exists but is deleted`() = runTest {
        val deletedEntity = gimmeEntityPayload(entityUri).copy(deletedAt = ngsiLdDateTime())
        coEvery { authorizationService.userCanModifyEntity(any(), any(), any()) } returns Unit.right()
        coEvery { authorizationService.userCanCreateEntity(any()) } returns Unit.right()
        coEvery { entityQueryService.retrieve(entityUri, false) } returns deletedEntity.right()
        coEvery { entityService.createEntityPayload(any(), any(), any()) } returns Unit.right()
        coEvery { entityService.upsertAttributes(any(), any()) } returns Unit.right()

        val expandedEntity = loadAndExpandSampleData("temporal/beehive_create_temporal_entity.jsonld")

        temporalService.createOrUpdateTemporalEntity(entityUri, expandedEntity).shouldSucceed()

        coVerifyOrder {
            authorizationService.userCanModifyEntity(deletedEntity, any(), any())
            authorizationService.userCanCreateEntity(any())
            entityService.createEntityPayload(any(), any(), any())
        }
    }

    @Test
    fun `createOrUpdateTemporalEntity should upsert a temporal entity when it exists and is not deleted`() = runTest {
        coEvery { authorizationService.userCanUpdateEntity(any()) } returns Unit.right()
        coEvery { entityQueryService.retrieve(entityUri, false) } returns gimmeEntityPayload(entityUri).right()
        coEvery { entityService.upsertAttributes(any(), any()) } returns Unit.right()

        val expandedEntity = loadAndExpandSampleData("temporal/beehive_create_temporal_entity.jsonld")

        temporalService.createOrUpdateTemporalEntity(entityUri, expandedEntity).shouldSucceed()
    }

    @Test
    fun `deleteEntity should permanently delete a temporal entity`() = runTest {
        coEvery { entityService.permanentlyDeleteEntity(any(), any()) } returns Unit.right()

        temporalService.deleteEntity(entityUri).shouldSucceed()

        coVerify(exactly = 1) {
            entityService.permanentlyDeleteEntity(entityUri)
        }
    }

    @Test
    fun `deleteAttribute should permanently delete a temporal attribute`() = runTest {
        coEvery { entityService.permanentlyDeleteAttribute(any(), any(), any(), any()) } returns Unit.right()

        temporalService.deleteAttribute(entityUri, INCOMING_IRI, null).shouldSucceed()

        coVerify(exactly = 1) {
            entityService.permanentlyDeleteAttribute(entityUri, INCOMING_IRI, null)
        }
    }

    @Test
    fun `deleteAttributeInstance should permanently delete a temporal attribute instance`() = runTest {
        val instanceId = "urn:ngsi-ld:Instance:01".toUri()

        coEvery { entityQueryService.checkEntityExistence(entityUri) } returns Unit.right()
        coEvery { authorizationService.userCanDeleteEntity(entityUri) } returns Unit.right()
        coEvery {
            attributeInstanceService.deleteInstance(entityUri, INCOMING_IRI, instanceId)
        } returns Unit.right()

        temporalService.deleteAttributeInstance(entityUri, INCOMING_IRI, instanceId).shouldSucceed()

        coVerify(exactly = 1) {
            attributeInstanceService.deleteInstance(entityUri, INCOMING_IRI, instanceId)
        }
    }
}
