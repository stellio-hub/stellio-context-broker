package com.egm.stellio.search.entity.service

import com.egm.stellio.search.common.config.SearchProperties
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.search.entity.model.OperationStatus
import com.egm.stellio.search.entity.model.SucceededAttributeOperationResult
import com.egm.stellio.search.entity.service.EntityEventService.Companion.EVENTS_MAY_BE_LOST_FLAG
import com.egm.stellio.search.support.EMPTY_PAYLOAD
import com.egm.stellio.shared.model.AttributeCreateEvent
import com.egm.stellio.shared.model.AttributeDeleteEvent
import com.egm.stellio.shared.model.AttributeUpdateEvent
import com.egm.stellio.shared.model.EntityCreateEvent
import com.egm.stellio.shared.model.EntityEvent
import com.egm.stellio.shared.model.EventsType
import com.egm.stellio.shared.model.ExpandedAttribute
import com.egm.stellio.shared.model.ExpandedAttributeInstance
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.util.AQUAC_COMPOUND_CONTEXT
import com.egm.stellio.shared.util.JsonLdUtils.expandAttribute
import com.egm.stellio.shared.util.JsonLdUtils.expandAttributes
import com.egm.stellio.shared.util.JsonUtils.deserializeAs
import com.egm.stellio.shared.util.JsonUtils.deserializeAsList
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.matchContent
import com.egm.stellio.shared.util.toUri
import com.egm.stellio.shared.web.DEFAULT_TENANT_NAME
import com.ninjasquad.springmockk.MockkBean
import com.ninjasquad.springmockk.MockkSpyBean
import io.mockk.MockKMatcherScope
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import kotlinx.coroutines.reactor.asCoroutineContext
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import org.apache.kafka.common.errors.RecordTooLargeException
import org.apache.kafka.common.errors.TopicAuthorizationException
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.KafkaException
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.ActiveProfiles
import reactor.util.context.Context
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, classes = [EntityEventService::class])
@ActiveProfiles("test")
@EnableConfigurationProperties(SearchProperties::class)
class EntityEventServiceTests {

    @MockkSpyBean
    private lateinit var entityEventService: EntityEventService

    @MockkBean(relaxed = true)
    private lateinit var kafkaTemplate: KafkaTemplate<String, String>

    @MockkBean(relaxed = true)
    private lateinit var kafkaHealthService: KafkaHealthService

    private val originalEntity =
        ExpandedEntity(loadSampleData("aquac/breedingService_expanded.jsonld").deserializeAsMap())
    private val updatedEntity =
        ExpandedEntity(loadSampleData("aquac/breedingService_updated_expanded.jsonld").deserializeAsMap())
    private val breedingServiceUri = "urn:ngsi-ld:BreedingService:0214".toUri()
    private val breedingServiceType = "https://ontology.eglobalmark.com/aquac#BreedingService"
    private val fishNameTerm = "fishName"
    private val fishNameProperty = "https://ontology.eglobalmark.com/aquac#$fishNameTerm"
    private val fishNumberTerm = "fishNumber"
    private val fishNumberProperty = "https://ontology.eglobalmark.com/aquac#$fishNumberTerm"
    private val fishName1DatasetUri = "urn:ngsi-ld:Dataset:fishName:1".toUri()
    private val fishName2DatasetUri = "urn:ngsi-ld:Dataset:fishName:2".toUri()
    private val fishNumberAttributeFragment =
        """
        {
            "type": "Property",
            "value": 120
        }            
        """.trimIndent()
    private val originalFishName1ExpandedAttributeFragment =
        """
        {
          "https://uri.etsi.org/ngsi-ld/datasetId": [
            {
              "@id": "urn:ngsi-ld:Dataset:fishName:1"
            }
          ],
          "@type": [
            "https://uri.etsi.org/ngsi-ld/Property"
          ],
          "https://uri.etsi.org/ngsi-ld/hasValue": [
            {
              "@value": "Trout"
            }
          ]
        }
        """.trimIndent()
    private val originalFishName2ExpandedAttributeFragment =
        """
        {
          "https://uri.etsi.org/ngsi-ld/datasetId": [
            {
              "@id": "urn:ngsi-ld:Dataset:fishName:2"
            }
          ],
          "@type": [
            "https://uri.etsi.org/ngsi-ld/Property"
          ],
          "https://uri.etsi.org/ngsi-ld/hasValue": [
            {
              "@value": "Salmon"
            }
          ]
        }
        """.trimIndent()
    private val fishNameAttributeFragment =
        """
        {
            "type": "Property",
            "datasetId": "$fishName1DatasetUri",
            "value": "Salmon"
        }
        """.trimIndent()

    @Test
    fun `publishEntityEvent should publish all events on the catch-all topic`() {
        every { kafkaTemplate.send(any(), any(), any()) } returns CompletableFuture()

        entityEventService.publishEntityEvent(
            EntityCreateEvent(
                null,
                DEFAULT_TENANT_NAME,
                breedingServiceUri,
                listOf(breedingServiceType),
                EMPTY_PAYLOAD
            )
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send("cim.entity._CatchAll", breedingServiceUri.toString(), any())
        }
    }

    @Test
    fun `publishEntityEvent should mark Kafka unavailable when publishing is not authorized`() {
        every { kafkaTemplate.send(any(), any(), any()) } returns
            CompletableFuture.failedFuture(TopicAuthorizationException("not allowed"))

        entityEventService.publishEntityEvent(
            EntityCreateEvent(
                null,
                DEFAULT_TENANT_NAME,
                breedingServiceUri,
                listOf(breedingServiceType),
                EMPTY_PAYLOAD
            )
        )

        verify { kafkaHealthService.markUnavailable(any()) }
    }

    @Test
    fun `publishEntityEvent should not mark Kafka unavailable when a single event cannot be published`() {
        every { kafkaTemplate.send(any(), any(), any()) } returns
            CompletableFuture.failedFuture(RecordTooLargeException("too large"))

        entityEventService.publishEntityEvent(
            EntityCreateEvent(
                null,
                DEFAULT_TENANT_NAME,
                breedingServiceUri,
                listOf(breedingServiceType),
                EMPTY_PAYLOAD
            )
        )

        verify(exactly = 0) { kafkaHealthService.markUnavailable(any()) }
    }

    @Test
    fun `publishEntityEvent should not throw when the send fails synchronously`() {
        every { kafkaTemplate.send(any(), any(), any()) } throws
            KafkaException("max.block.ms elapsed")

        entityEventService.publishEntityEvent(
            EntityCreateEvent(
                null,
                DEFAULT_TENANT_NAME,
                breedingServiceUri,
                listOf(breedingServiceType),
                EMPTY_PAYLOAD
            )
        )

        verify(exactly = 0) { kafkaHealthService.markUnavailable(any()) }
    }

    @Test
    fun `publishEntityCreateEvent should publish an ENTITY_CREATE event`() = runTest {
        every { kafkaTemplate.send(any(), any(), any()) } returns CompletableFuture()

        entityEventService.publishEntityCreateEvent(
            null,
            originalEntity
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send("cim.entity._CatchAll", breedingServiceUri.toString(), any())
        }
    }

    @Test
    fun `publishEntityDeleteEvent should publish an ENTITY_DELETE event`() = runTest {
        val entity = mockk<Entity>(relaxed = true) {
            every { entityId } returns breedingServiceUri
        }
        every { kafkaTemplate.send(any(), any(), any()) } returns CompletableFuture()

        entityEventService.publishEntityDeleteEvent(null, entity, ExpandedEntity(emptyMap()))

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send("cim.entity._CatchAll", breedingServiceUri.toString(), any())
        }
    }

    @Test
    fun `publishAttributeChangeEvents should publish an ATTRIBUTE_CREATE event on append`() = runTest {
        val expandedAttribute =
            expandAttribute(fishNumberTerm, fishNumberAttributeFragment, listOf(AQUAC_COMPOUND_CONTEXT))
        entityEventService.publishAttributeChangeEvents(
            "sub",
            ExpandedEntity(emptyMap()),
            updatedEntity,
            listOf(
                SucceededAttributeOperationResult(
                    attributeName = fishNumberProperty,
                    operationStatus = OperationStatus.CREATED,
                    newExpandedValue = expandedAttribute.second[0]
                )
            )
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send(
                any(),
                any(),
                matchEvent<AttributeCreateEvent> {
                    it.operationType == EventsType.ATTRIBUTE_CREATE &&
                        it.sub == "sub" &&
                        it.entityId == breedingServiceUri &&
                        it.entityTypes == listOf(breedingServiceType) &&
                        it.attributeName == fishNumberProperty &&
                        it.datasetId == null &&
                        it.operationPayload.matchContent(serializedAttributePayload(expandedAttribute))
                }
            )
        }
    }

    @Test
    fun `publishAttributeChangeEvents should publish CREATE and UPDATE events on append and replace`() =
        runTest {
            val attributesPayload = """
                {
                    "$fishNameTerm": $fishNameAttributeFragment,
                    "$fishNumberTerm": $fishNumberAttributeFragment
                }
            """.trimIndent()
            val jsonLdAttributes = expandAttributes(attributesPayload, listOf(AQUAC_COMPOUND_CONTEXT))
            val operationResult = listOf(
                SucceededAttributeOperationResult(
                    attributeName = fishNumberProperty,
                    operationStatus = OperationStatus.CREATED,
                    newExpandedValue = jsonLdAttributes[fishNumberProperty]!![0]
                ),
                SucceededAttributeOperationResult(
                    attributeName = fishNameProperty,
                    datasetId = fishName1DatasetUri,
                    operationStatus = OperationStatus.UPDATED,
                    newExpandedValue = jsonLdAttributes[fishNameProperty]!![0]
                )
            )

            entityEventService.publishAttributeChangeEvents(
                null,
                originalEntity,
                updatedEntity,
                operationResult
            )

            verify(timeout = SEND_TIMEOUT_MS) {
                kafkaTemplate.send(
                    any(),
                    any(),
                    matchEvent<EntityEvent> { entityEvent ->
                        when (entityEvent) {
                            is AttributeCreateEvent ->
                                listOf(entityEvent).any {
                                    it.entityId == breedingServiceUri &&
                                        it.entityTypes == listOf(breedingServiceType) &&
                                        it.attributeName == fishNumberProperty &&
                                        it.datasetId == null &&
                                        it.operationPayload.matchContent(serializedAttributePayload(jsonLdAttributes))
                                }

                            is AttributeUpdateEvent ->
                                listOf(entityEvent).any {
                                    it.entityId == breedingServiceUri &&
                                        it.entityTypes == listOf(breedingServiceType) &&
                                        it.attributeName == fishNameProperty &&
                                        it.datasetId == fishName1DatasetUri &&
                                        it.previousPayload.matchContent(originalFishName1ExpandedAttributeFragment) &&
                                        it.operationPayload.matchContent(
                                            serializedAttributePayload(jsonLdAttributes, fishNameProperty)
                                        )
                                }

                            else -> false
                        }
                    }
                )
            }
        }

    @Test
    fun `publishAttributeChangeEvents should publish ATTRIBUTE_UPDATE events on two replaced attributes`() = runTest {
        val attributesPayload =
            """
            {
                "$fishNameTerm": $fishNameAttributeFragment,
                "$fishNumberTerm": $fishNumberAttributeFragment
            }
            """.trimIndent()
        val jsonLdAttributes = expandAttributes(attributesPayload, listOf(AQUAC_COMPOUND_CONTEXT))
        val operationResult = listOf(
            SucceededAttributeOperationResult(
                attributeName = fishNumberProperty,
                operationStatus = OperationStatus.UPDATED,
                newExpandedValue = jsonLdAttributes[fishNumberProperty]!![0]
            ),
            SucceededAttributeOperationResult(
                attributeName = fishNameProperty,
                datasetId = fishName1DatasetUri,
                operationStatus = OperationStatus.UPDATED,
                newExpandedValue = jsonLdAttributes[fishNameProperty]!![0]
            )
        )

        entityEventService.publishAttributeChangeEvents(
            null,
            originalEntity,
            updatedEntity,
            operationResult
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send(
                any(),
                any(),
                matchEvent<AttributeUpdateEvent> { entityEvent ->
                    listOf(entityEvent).all {
                        it.operationType == EventsType.ATTRIBUTE_UPDATE &&
                            it.entityId == breedingServiceUri &&
                            it.entityTypes == listOf(breedingServiceType) &&
                            (it.attributeName == fishNameProperty || it.attributeName == fishNumberProperty) &&
                            (it.datasetId == fishName1DatasetUri || it.datasetId == null) &&
                            (
                                it.operationPayload.matchContent(serializedAttributePayload(jsonLdAttributes)) ||
                                    it.operationPayload.matchContent(
                                        serializedAttributePayload(jsonLdAttributes, fishNameProperty)
                                    )
                                )
                    }
                }
            )
        }
    }

    @Test
    fun `publishAttributeChangeEvents should publish ATTRIBUTE_UPDATE events on multi-attribute replace`() = runTest {
        val fishNameAttributeFragment2 =
            """
            {
                "type":"Property",
                "datasetId":"$fishName2DatasetUri",
                "value":"Salmon2"
            }            
            """.trimIndent()
        val attributePayload =
            """
            {
                "$fishNameTerm": [$fishNameAttributeFragment, $fishNameAttributeFragment2]
            }
            """.trimIndent()
        val jsonLdAttributes = expandAttributes(attributePayload, listOf(AQUAC_COMPOUND_CONTEXT))
        val operationResult = listOf(
            SucceededAttributeOperationResult(
                attributeName = fishNameProperty,
                datasetId = fishName1DatasetUri,
                operationStatus = OperationStatus.UPDATED,
                newExpandedValue = jsonLdAttributes[fishNameProperty]!![0]
            ),
            SucceededAttributeOperationResult(
                attributeName = fishNameProperty,
                datasetId = fishName2DatasetUri,
                operationStatus = OperationStatus.UPDATED,
                newExpandedValue = jsonLdAttributes[fishNameProperty]!![1]
            )
        )

        entityEventService.publishAttributeChangeEvents(
            null,
            originalEntity,
            updatedEntity,
            operationResult
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send(
                any(),
                any(),
                matchEvent<AttributeUpdateEvent> { entityEvent ->
                    listOf(entityEvent).all {
                        it.operationType == EventsType.ATTRIBUTE_UPDATE &&
                            it.entityId == breedingServiceUri &&
                            it.entityTypes == listOf(breedingServiceType) &&
                            it.attributeName == fishNameProperty &&
                            (it.datasetId == fishName1DatasetUri || it.datasetId == fishName2DatasetUri) &&
                            (
                                it.previousPayload.matchContent(originalFishName1ExpandedAttributeFragment) ||
                                    it.previousPayload.matchContent(originalFishName2ExpandedAttributeFragment)
                                ) &&
                            (
                                it.operationPayload.matchContent(
                                    serializedAttributePayload(jsonLdAttributes, fishNameProperty)
                                ) ||
                                    it.operationPayload.matchContent(
                                        serializedAttributePayload(jsonLdAttributes, fishNameProperty, 1)
                                    )
                                )
                    }
                }
            )
        }
    }

    @Test
    fun `publishAttributeChangeEvents should publish ATTRIBUTE_UPDATE event if an attribute is updated`() = runTest {
        val expandedAttribute = expandAttribute(
            fishNameTerm,
            fishNameAttributeFragment,
            listOf(AQUAC_COMPOUND_CONTEXT)
        )
        val operationResult = listOf(
            SucceededAttributeOperationResult(
                attributeName = fishNameProperty,
                datasetId = fishName1DatasetUri,
                operationStatus = OperationStatus.UPDATED,
                newExpandedValue = expandedAttribute.second[0]
            )
        )

        entityEventService.publishAttributeChangeEvents(
            null,
            originalEntity,
            updatedEntity,
            operationResult
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send(
                any(),
                any(),
                matchEvent<AttributeUpdateEvent> {
                    it.operationType == EventsType.ATTRIBUTE_UPDATE &&
                        it.entityId == breedingServiceUri &&
                        it.entityTypes == listOf(breedingServiceType) &&
                        it.attributeName == fishNameProperty &&
                        it.datasetId == fishName1DatasetUri &&
                        it.operationPayload.matchContent(serializedAttributePayload(expandedAttribute))
                }
            )
        }
    }

    @Test
    fun `publishAttributeChangeEvents should publish ATTRIBUTE_DELETE event on delete during update`() = runTest {
        entityEventService.publishAttributeChangeEvents(
            null,
            originalEntity,
            updatedEntity,
            listOf(
                SucceededAttributeOperationResult(
                    fishNameProperty,
                    fishName1DatasetUri,
                    OperationStatus.DELETED,
                    emptyMap()
                )
            )
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send(
                any(),
                any(),
                matchEvent<AttributeDeleteEvent> { entityEvent ->
                    listOf(entityEvent).all {
                        it.operationType == EventsType.ATTRIBUTE_DELETE &&
                            it.entityId == breedingServiceUri &&
                            it.entityTypes == listOf(breedingServiceType) &&
                            it.attributeName == fishNameProperty &&
                            it.datasetId == fishName1DatasetUri &&
                            it.previousPayload.matchContent(originalFishName1ExpandedAttributeFragment)
                    }
                }
            )
        }
    }

    @Test
    fun `publishAttributeDeleteEvent should publish ATTRIBUTE_DELETE event when an instance is deleted`() = runTest {
        entityEventService.publishAttributeDeleteEvent(
            null,
            originalEntity,
            updatedEntity,
            SucceededAttributeOperationResult(
                fishNameProperty,
                fishName1DatasetUri,
                OperationStatus.DELETED,
                emptyMap()
            )
        )

        verify(timeout = SEND_TIMEOUT_MS) {
            kafkaTemplate.send(
                any(),
                any(),
                matchEvent<AttributeDeleteEvent> { entityEvent ->
                    listOf(entityEvent).all {
                        it.operationType == EventsType.ATTRIBUTE_DELETE &&
                            it.entityId == breedingServiceUri &&
                            it.entityTypes == listOf(breedingServiceType) &&
                            it.attributeName == fishNameProperty &&
                            it.datasetId == fishName1DatasetUri &&
                            it.previousPayload.matchContent(originalFishName1ExpandedAttributeFragment)
                    }
                }
            )
        }
    }

    @Test
    fun `publishAttributeDeleteAllEvent should publish one ATTRIBUTE_DELETE event with all the deleted instances`() =
        runTest {
            val entityWithoutFishName = ExpandedEntity(updatedEntity.members.minus(fishNameProperty))

            entityEventService.publishAttributeDeleteAllEvent(
                null,
                originalEntity,
                entityWithoutFishName,
                listOf(fishName1DatasetUri, fishName2DatasetUri).map {
                    SucceededAttributeOperationResult(fishNameProperty, it, OperationStatus.DELETED, emptyMap())
                }
            )

            verify(timeout = SEND_TIMEOUT_MS) {
                kafkaTemplate.send(
                    any(),
                    any(),
                    matchEvent<AttributeDeleteEvent> {
                        it.deleteAll &&
                            it.attributeName == fishNameProperty &&
                            it.datasetId == null &&
                            it.previousPayload.deserializeAsList().size == 2 &&
                            (it.updatedEntity.deserializeAsMap()[fishNameProperty] as List<*>).size == 2
                    }
                )
            }
            verify(exactly = 1) { kafkaTemplate.send(any(), any(), any<String>()) }
        }

    @Test
    fun `publishAttributeDeletesOnEntityDeleteEvent should publish one ATTRIBUTE_DELETE event per attribute`() =
        runTest {
            val deletedEntity = ExpandedEntity(
                updatedEntity.members.minus(fishNameProperty).minus(fishNumberProperty)
            )

            entityEventService.publishAttributeDeletesOnEntityDeleteEvent(
                null,
                originalEntity,
                deletedEntity,
                listOf(
                    SucceededAttributeOperationResult(
                        fishNameProperty,
                        fishName1DatasetUri,
                        OperationStatus.DELETED,
                        emptyMap()
                    ),
                    SucceededAttributeOperationResult(fishNumberProperty, null, OperationStatus.DELETED, emptyMap()),
                    SucceededAttributeOperationResult(
                        fishNameProperty,
                        fishName2DatasetUri,
                        OperationStatus.DELETED,
                        emptyMap()
                    )
                )
            )

            verify(timeout = SEND_TIMEOUT_MS) {
                kafkaTemplate.send(
                    any(),
                    any(),
                    matchEvent<AttributeDeleteEvent> {
                        it.deleteAll &&
                            it.attributeName == fishNameProperty &&
                            it.previousPayload.deserializeAsList().size == 2
                    }
                )
            }
            verify(timeout = SEND_TIMEOUT_MS) {
                kafkaTemplate.send(
                    any(),
                    any(),
                    matchEvent<AttributeDeleteEvent> { !it.deleteAll && it.attributeName == fishNumberProperty }
                )
            }
            verify(exactly = 2) { kafkaTemplate.send(any(), any(), any<String>()) }
        }

    @Test
    fun `publishEntityCreateEvent should flag the request when Kafka is unavailable`() = runTest {
        every { kafkaHealthService.isAvailable() } returns false

        assertThat(publishEntityCreateEventWithFlag()).isTrue()
    }

    @Test
    fun `publishEntityCreateEvent should not flag the request when Kafka is available`() = runTest {
        every { kafkaHealthService.isAvailable() } returns true

        assertThat(publishEntityCreateEventWithFlag()).isFalse()
    }

    @Test
    fun `publishEntityCreateEvent should drop the events that do not fit in the queue`() = runTest {
        val sendStarted = CountDownLatch(1)
        val releaseSend = CountDownLatch(1)
        val blockingKafkaTemplate = mockk<KafkaTemplate<String, String>>()
        every { blockingKafkaTemplate.send(any(), any(), any()) } answers {
            sendStarted.countDown()
            releaseSend.await(SEND_TIMEOUT_MS, TimeUnit.MILLISECONDS)
            CompletableFuture()
        }
        val boundedEntityEventService = EntityEventService(
            blockingKafkaTemplate,
            kafkaHealthService,
            SearchProperties(onOwnerDeleteCascadeEntities = false, entityEventsQueueCapacity = 1)
        )

        // the first event is taken by the sender and blocks it, the second one fills the queue
        boundedEntityEventService.publishEntityCreateEvent(null, originalEntity)
        sendStarted.await(SEND_TIMEOUT_MS, TimeUnit.MILLISECONDS)
        boundedEntityEventService.publishEntityCreateEvent(null, originalEntity)
        boundedEntityEventService.publishEntityCreateEvent(null, originalEntity)
        releaseSend.countDown()
        boundedEntityEventService.stopSender()

        verify(exactly = 2) { blockingKafkaTemplate.send(any(), any(), any()) }
    }

    private suspend fun publishEntityCreateEventWithFlag(): Boolean {
        val eventsMayBeLost = AtomicBoolean(false)
        withContext(Context.of(EVENTS_MAY_BE_LOST_FLAG, eventsMayBeLost).asCoroutineContext()) {
            entityEventService.publishEntityCreateEvent(null, originalEntity)
        }
        return eventsMayBeLost.get()
    }

    private fun serializedAttributePayload(
        jsonLdAttributes: ExpandedAttributeInstance,
        attributeName: ExpandedTerm = fishNumberProperty,
        index: Int = 0
    ): String =
        serializeObject(jsonLdAttributes[attributeName]!![index])

    private fun serializedAttributePayload(
        expandedAttribute: ExpandedAttribute,
        index: Int = 0
    ): String =
        serializeObject(expandedAttribute.second[index])

    private inline fun <reified T : EntityEvent> MockKMatcherScope.matchEvent(
        crossinline predicate: (T) -> Boolean
    ): String =
        match { payload -> (deserializeAs<EntityEvent>(payload) as? T)?.let(predicate) ?: false }

    companion object {
        private const val SEND_TIMEOUT_MS = 2_000L
    }
}
