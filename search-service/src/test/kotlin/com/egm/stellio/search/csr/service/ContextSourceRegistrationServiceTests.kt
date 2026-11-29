package com.egm.stellio.search.csr.service

import com.egm.stellio.search.csr.model.CSRFilters
import com.egm.stellio.search.csr.model.ContextSourceRegistration
import com.egm.stellio.search.csr.model.Operation
import com.egm.stellio.search.csr.model.RegistrationInfo
import com.egm.stellio.search.support.WithKafkaContainer
import com.egm.stellio.search.support.WithTimescaleContainer
import com.egm.stellio.shared.model.AlreadyExistsException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.DEVICE_IRI
import com.egm.stellio.shared.util.ErrorMessages.Csr.csrNotFoundMessage
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.LUMINOSITY_IRI
import com.egm.stellio.shared.util.TEMPERATURE_IRI
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.ngsiLdDateTime
import com.egm.stellio.shared.util.shouldFail
import com.egm.stellio.shared.util.shouldFailWith
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.shouldSucceedWith
import com.egm.stellio.shared.util.toUri
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertInstanceOf
import org.junit.jupiter.api.assertNotNull
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate
import org.springframework.data.r2dbc.core.delete
import org.springframework.data.relational.core.query.Criteria.where
import org.springframework.data.relational.core.query.Query.query
import org.springframework.data.relational.core.query.Update
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.TestPropertySource

@SpringBootTest
@ActiveProfiles("test")
@TestPropertySource(properties = ["application.authentication.enabled=false"])
class ContextSourceRegistrationServiceTests : WithTimescaleContainer, WithKafkaContainer() {

    @Autowired
    private lateinit var contextSourceRegistrationService: ContextSourceRegistrationService

    @Autowired
    private lateinit var r2dbcEntityTemplate: R2dbcEntityTemplate

    @AfterEach
    fun deleteContextSourceRegistrations() {
        r2dbcEntityTemplate.delete<ContextSourceRegistration>()
            .all()
            .block()
    }

    fun loadAndDeserializeContextSourceRegistration(
        filename: String,
        contexts: List<String> = APIC_COMPOUND_CONTEXTS
    ): ContextSourceRegistration {
        val csrPayload = loadSampleData(filename)
        return deserializeContextSourceRegistration(csrPayload, contexts)
    }

    // validation prevents creating an already expired CSR, so make it expire directly in the DB
    private suspend fun expireContextSourceRegistration(csr: ContextSourceRegistration) {
        r2dbcEntityTemplate.update(
            query(where("id").`is`(csr.id)),
            Update.update("expires_at", ngsiLdDateTime().minusMinutes(1)),
            ContextSourceRegistration::class.java
        ).awaitSingle()
    }

    fun deserializeContextSourceRegistration(
        csrPayload: String,
        contexts: List<String> = APIC_COMPOUND_CONTEXTS
    ): ContextSourceRegistration =
        ContextSourceRegistration.deserialize(csrPayload.deserializeAsMap(), contexts)
            .shouldSucceedAndResult()

    @Test
    fun `create a second CSR with the same id should return an AlreadyExist error`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.create(contextSourceRegistration).shouldSucceed()
        contextSourceRegistrationService.create(contextSourceRegistration).shouldFailWith {
            it is AlreadyExistsException
        }
    }

    @Test
    fun `get a minimal CSR should return the created CSR`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.create(contextSourceRegistration).shouldSucceed()

        contextSourceRegistrationService.getById(
            contextSourceRegistration.id
        ).shouldSucceedWith {
            assertEquals(contextSourceRegistration, it)
        }
    }

    @Test
    fun `get a full CSR should return the created CSR`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_full.json")
        contextSourceRegistrationService.create(contextSourceRegistration).shouldSucceed()

        contextSourceRegistrationService.getById(
            contextSourceRegistration.id
        ).shouldSucceedWith {
            assertEquals(contextSourceRegistration, it)
        }
    }

    @Test
    fun `query CSR on entities ids should return a CSR matching this id uniquely`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.create(contextSourceRegistration).shouldSucceed()

        val matchingCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(ids = setOf("urn:ngsi-ld:BeeHive:A456".toUri()))
        )

        assertEquals(1, matchingCsrs.size)
    }

    @Test
    fun `query CSR on entities ids should return a CSR matching this id in one of the entities`() = runTest {
        val contextSourceRegistration =
            deserializeContextSourceRegistration(
                """
                {
                  "id": "urn:ngsi-ld:ContextSourceRegistration:1",
                  "type": "ContextSourceRegistration",
                  "information": [
                    {
                      "entities": [
                        {
                          "id": "urn:ngsi-ld:Vehicle:A456",
                          "type": "Vehicle"
                        },
                        {
                          "id": "urn:ngsi-ld:Vehicle:A457",
                          "type": "Vehicle"
                        }
                      ]
                    }
                  ],
                  "endpoint": "http://my.csr.endpoint/"
                }                    
                """.trimIndent()
            )
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val matchingCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(ids = setOf("urn:ngsi-ld:Vehicle:A456".toUri()))
        )

        assertEquals(1, matchingCsrs.size)
    }

    @Test
    fun `query CSR on entities ids should return a CSR matching this id on idPattern`() = runTest {
        val contextSourceRegistration =
            deserializeContextSourceRegistration(
                """
                {
                  "id": "urn:ngsi-ld:ContextSourceRegistration:1",
                  "type": "ContextSourceRegistration",
                  "information": [
                    {
                      "entities": [
                        {
                          "idPattern": "urn:ngsi-ld:Vehicle:A4*",
                          "type": "Vehicle"
                        }
                      ]
                    }
                  ],
                  "endpoint": "http://my.csr.endpoint/"
                }                    
                """.trimIndent()
            )
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val matchingCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(ids = setOf("urn:ngsi-ld:Vehicle:A456".toUri()))
        )

        assertEquals(1, matchingCsrs.size)
    }

    @Test
    fun `query CSR on entities ids should return a CSR matching this id on idPattern but not on id`() = runTest {
        val contextSourceRegistration =
            deserializeContextSourceRegistration(
                """
                {
                  "id": "urn:ngsi-ld:ContextSourceRegistration:1",
                  "type": "ContextSourceRegistration",
                  "information": [
                    {
                      "entities": [
                        {
                          "idPattern": "urn:ngsi-ld:Vehicle:A4*",
                          "type": "Vehicle"
                        },
                        {
                          "id": "urn:ngsi-ld:Vehicle:B123",
                          "type": "Vehicle"
                        }
                      ]
                    }
                  ],
                  "endpoint": "http://my.csr.endpoint/"
                }                    
                """.trimIndent()
            )
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val matchingCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(ids = setOf("urn:ngsi-ld:Vehicle:A456".toUri()))
        )

        assertEquals(1, matchingCsrs.size)
    }

    @Test
    fun `query CSR on entities ids should return a single CSR when entities matches twice`() = runTest {
        val contextSourceRegistration =
            deserializeContextSourceRegistration(
                """
                {
                  "id": "urn:ngsi-ld:ContextSourceRegistration:1",
                  "type": "ContextSourceRegistration",
                  "information": [
                    {
                      "entities": [
                        {
                          "idPattern": "urn:ngsi-ld:Vehicle:A4*",
                          "type": "Vehicle"
                        },
                        {
                          "id": "urn:ngsi-ld:Vehicle:A456",
                          "type": "Vehicle"
                        }
                      ]
                    }
                  ],
                  "endpoint": "http://my.csr.endpoint/"
                }                    
                """.trimIndent()
            )
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val matchingCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(ids = setOf("urn:ngsi-ld:Vehicle:A456".toUri()))
        )

        assertEquals(1, matchingCsrs.size)
    }

    @Test
    fun `query CSR on entities ids should return an empty list if no CSR matches`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val matchingCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(ids = setOf("urn:ngsi-ld:Vehicle:A457".toUri()))
        )

        assertTrue(matchingCsrs.isEmpty())
    }

    @Test
    fun `query on CSR operations should filter the result`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val oneMatchingOperationCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(operations = listOf(Operation.FEDERATION_OPS))
        )
        assertEquals(1, oneMatchingOperationCsrs.size)

        val twoOperationOneMatchingCsrs = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(operations = listOf(Operation.FEDERATION_OPS, Operation.CREATE_ENTITY))
        )
        assertEquals(1, twoOperationOneMatchingCsrs.size)

        val notMatchingCsr = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(operations = listOf(Operation.CREATE_ENTITY))
        )
        assertTrue(notMatchingCsr.isEmpty())
        val twoOperationsNotMatchingCsr = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(operations = listOf(Operation.CREATE_ENTITY, Operation.RETRIEVE_OPS))
        )
        assertTrue(twoOperationsNotMatchingCsr.isEmpty())
    }

    @Test
    fun `query on CSR entity types should filter the result`() = runTest {
        val csr =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.upsert(csr).shouldSucceed()
        val oneCsrMatching = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(typeSelection = BEEHIVE_IRI)
        )
        assertEquals(listOf(csr), oneCsrMatching)

        val multipleTypesOneCsrMatching = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(typeSelection = "$BEEHIVE_IRI|$DEVICE_IRI")
        )
        assertEquals(listOf(csr), multipleTypesOneCsrMatching)

        val notMatchingCsr = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(typeSelection = "INVALID")
        )
        assertTrue(notMatchingCsr.isEmpty())
    }

    @Test
    fun `query on CSR entity idPattern should filter the result`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val oneCsrMatching = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(idPattern = ".*")
        )
        assertEquals(listOf(contextSourceRegistration), oneCsrMatching)

        val notMatchingCsr = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(idPattern = "INVALID")
        )
        assertTrue(notMatchingCsr.isEmpty())
    }

    @Test
    fun `query on CSR information attributes should filter the result`() = runTest {
        val newCsr =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
                .copy(
                    information = listOf(
                        RegistrationInfo(null, listOf(TEMPERATURE_IRI), null)
                    )
                )

        contextSourceRegistrationService.upsert(newCsr).shouldSucceed()

        val oneCsrMatching = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(attrs = setOf(TEMPERATURE_IRI))
        )
        assertEquals(listOf(newCsr), oneCsrMatching)

        val notMatchingCsr = contextSourceRegistrationService.getContextSourceRegistrations(
            CSRFilters(attrs = setOf(LUMINOSITY_IRI))
        )
        assertThat(notMatchingCsr).isEmpty()
    }

    @Test
    fun `count should apply the filter`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        val count = contextSourceRegistrationService.getContextSourceRegistrationsCount(
            CSRFilters(idPattern = ".*")
        )
        assertEquals(1, count.getOrNull())

        val countEmpty = contextSourceRegistrationService.getContextSourceRegistrationsCount(
            CSRFilters(idPattern = "INVALID")
        )
        assertEquals(0, countEmpty.getOrNull())
    }

    @Test
    fun `create a CSR whose expiresAt is in the past should return a BadRequestData error`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
                .copy(expiresAt = ngsiLdDateTime().minusMinutes(1))

        contextSourceRegistrationService.create(contextSourceRegistration).shouldFailWith {
            it is BadRequestDataException
        }
    }

    @Test
    fun `upsert a CSR without expiresAt should remove a previously set expiresAt`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_full.json")
        contextSourceRegistrationService.create(contextSourceRegistration).shouldSucceed()

        contextSourceRegistrationService.upsert(contextSourceRegistration.copy(expiresAt = null)).shouldSucceed()

        contextSourceRegistrationService.getById(contextSourceRegistration.id).shouldSucceedWith {
            assertNull(it.expiresAt)
        }
    }

    @Test
    fun `query CSR should not return an expired CSR unless asked to`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.create(contextSourceRegistration).shouldSucceed()
        expireContextSourceRegistration(contextSourceRegistration)

        assertThat(contextSourceRegistrationService.getContextSourceRegistrations()).isEmpty()
        assertEquals(0, contextSourceRegistrationService.getContextSourceRegistrationsCount().getOrNull())

        assertThat(contextSourceRegistrationService.getContextSourceRegistrations(includeExpired = true))
            .hasSize(1)
        assertEquals(
            1,
            contextSourceRegistrationService.getContextSourceRegistrationsCount(includeExpired = true).getOrNull()
        )
    }

    @Test
    fun `update the status of a CSR should succeed`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        contextSourceRegistrationService.updateContextSourceStatus(contextSourceRegistration, false)

        contextSourceRegistrationService.getById(contextSourceRegistration.id).shouldSucceedWith {
            assertEquals(ContextSourceRegistration.StatusType.FAILED, it.status)
            assertEquals(1, it.timesSent)
            assertEquals(1, it.timesFailed)
            assertNotNull(it.lastFailure)
        }
    }

    @Test
    fun `delete an existing CSR should succeed`() = runTest {
        val contextSourceRegistration =
            loadAndDeserializeContextSourceRegistration("csr/contextSourceRegistration_minimal_entities.json")
        contextSourceRegistrationService.upsert(contextSourceRegistration).shouldSucceed()

        contextSourceRegistrationService.delete(contextSourceRegistration.id).shouldSucceed()

        contextSourceRegistrationService.getById(contextSourceRegistration.id).shouldFail {
            assertInstanceOf<ResourceNotFoundException>(it)
            assertEquals(csrNotFoundMessage(contextSourceRegistration.id), it.message)
        }
    }

    @Test
    fun `delete a non existing CSR should return a RessourceNotFound error`() = runTest {
        val id = "urn:ngsi-ld:ContextSourceRegistration:UnknownContextSourceRegistration".toUri()
        contextSourceRegistrationService.delete(
            id
        ).shouldFail {
            assertInstanceOf<ResourceNotFoundException>(it)
            assertEquals(csrNotFoundMessage(id), it.message)
        }
    }
}
