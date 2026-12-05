package com.egm.stellio.subscription.listener

import com.egm.stellio.shared.model.AttributeCreateEvent
import com.egm.stellio.shared.model.AttributeDeleteEvent
import com.egm.stellio.shared.model.AttributeUpdateEvent
import com.egm.stellio.shared.model.EntityCreateEvent
import com.egm.stellio.shared.model.EntityDeleteEvent
import com.egm.stellio.shared.model.EntityEvent
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.OperationNotSupportedException
import com.egm.stellio.shared.util.JsonUtils.deserializeAs
import com.egm.stellio.shared.util.JsonUtils.deserializeAsList
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.JsonUtils.deserializeExpandedPayload
import com.egm.stellio.shared.util.NGSILD_TENANT_HEADER
import com.egm.stellio.subscription.model.NotificationTrigger
import com.egm.stellio.subscription.service.NotificationService
import kotlinx.coroutines.reactor.ReactorContext
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import reactor.util.context.Context
import java.net.URI

@Component
class EntityEventListenerService(
    private val notificationService: NotificationService
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    // block the Kafka consumer poll thread until the event is fully processed, so only ack
    // (and poll for more records) once downstream processing has actually kept up (see issue #1866)
    @KafkaListener(topics = ["cim.entity._CatchAll"], groupId = "context_subscription")
    fun processMessage(content: String) = runBlocking {
        dispatchEntityEvent(content)
    }

    internal suspend fun dispatchEntityEvent(content: String) {
        kotlin.runCatching {
            val entityEvent = deserializeAs<EntityEvent>(content)
            val tenantName = entityEvent.tenantName
            logger.debug(
                "Handling {} event for entity {} in tenant {}",
                entityEvent.operationType,
                entityEvent.entityId,
                entityEvent.tenantName
            )
            when (entityEvent) {
                is EntityCreateEvent -> handleEntityEvent(
                    tenantName,
                    null,
                    null,
                    entityEvent.getEntity(),
                    NotificationTrigger.ENTITY_CREATED
                )
                is EntityDeleteEvent -> handleEntityEvent(
                    tenantName,
                    null,
                    entityEvent.getEntity()?.deserializeExpandedPayload(),
                    entityEvent.updatedEntity,
                    NotificationTrigger.ENTITY_DELETED
                )
                is AttributeCreateEvent -> handleEntityEvent(
                    tenantName,
                    Pair(entityEvent.attributeName, entityEvent.datasetId),
                    null,
                    entityEvent.getEntity(),
                    NotificationTrigger.ATTRIBUTE_CREATED
                )
                is AttributeUpdateEvent -> handleEntityEvent(
                    tenantName,
                    Pair(entityEvent.attributeName, entityEvent.datasetId),
                    mapOf(entityEvent.attributeName to listOf(entityEvent.previousPayload.deserializeAsMap())),
                    entityEvent.getEntity(),
                    NotificationTrigger.ATTRIBUTE_UPDATED
                )
                is AttributeDeleteEvent -> handleEntityEvent(
                    tenantName,
                    Pair(entityEvent.attributeName, entityEvent.datasetId),
                    entityEvent.previousAttribute(),
                    entityEvent.getEntity(),
                    NotificationTrigger.ATTRIBUTE_DELETED
                )
            }
        }.onFailure {
            logger.warn("Entity event processing has failed: ${it.message}", it)
        }
    }

    private suspend fun handleEntityEvent(
        tenantName: String,
        updatedAttribute: Pair<ExpandedTerm, URI?>?,
        previousPayload: Map<String, List<Any>>? = null,
        updatedEntity: String,
        notificationTrigger: NotificationTrigger
    ) {
        updatedAttribute?.let {
            logger.debug("Attribute considered in the event: {}", updatedAttribute)
        }
        val expandedEntity = ExpandedEntity(updatedEntity.deserializeAsMap())

        val notificationResult = withContext(ReactorContext(Context.of(NGSILD_TENANT_HEADER, tenantName))) {
            notificationService.notifyMatchingSubscribers(
                tenantName,
                updatedAttribute,
                previousPayload,
                expandedEntity,
                notificationTrigger
            )
        }

        notificationResult.fold({
            if (it is OperationNotSupportedException)
                logger.info(it.message)
            else
                logger.error("Error when trying to notifiy subscribers: {}", it.message, it)
        }, { results ->
            val (succeeded, failed) = results.partition { it.third }.let { Pair(it.first.size, it.second.size) }
            logger.debug("Notified ${succeeded + failed} subscribers (success : $succeeded / failure : $failed)")
        })
    }

    private fun AttributeDeleteEvent.previousAttribute(): Map<String, List<Any>> =
        mapOf(
            attributeName to
                if (deleteAll) previousPayload.deserializeAsList()
                else listOf(previousPayload.deserializeAsMap())
        )
}
