package com.egm.stellio.search.csr.model

import com.egm.stellio.search.csr.CsrUtils.gimmeRawCSR
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.KeyValuePair
import com.egm.stellio.shared.model.NGSILD_CSR_TERM
import com.egm.stellio.shared.model.NGSILD_EXPIRES_AT_TERM
import com.egm.stellio.shared.model.NGSILD_ID_TERM
import com.egm.stellio.shared.model.NGSILD_NULL
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXT
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.MANAGED_BY_IRI
import com.egm.stellio.shared.util.NAME_IRI
import com.egm.stellio.shared.util.TEMPERATURE_IRI
import com.egm.stellio.shared.util.expandJsonLdEntity
import com.egm.stellio.shared.util.ngsiLdDateTime
import com.egm.stellio.shared.util.shouldFail
import com.egm.stellio.shared.util.shouldFailWith
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.shouldSucceedWith
import com.egm.stellio.shared.util.toUri
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertInstanceOf
import java.net.URI

class ContextSourceRegistrationTests {

    private val endpoint = "http://my.csr.endpoint/"

    private val entityPayload = """
        {
            "id": "urn:ngsi-ld:Entity:01",
            "type": "Entity",
            "name": {
                "type": "Property",
                "value": "An entity"
            },
            "managedBy": {
                 "type": "Relationship",
                 "datasetId": "urn:ngsi-ld:Dataset:french-name",
                 "object": "urn:ngsi-ld:Apiculteur:1230"
            },
            "@context": [ "$APIC_COMPOUND_CONTEXT" ]
        }
    """.trimIndent()

    @Test
    fun `validate should reject a CSR with an empty id`() = runTest {
        val payload = mapOf(
            "id" to "",
            "type" to NGSILD_CSR_TERM,
            "information" to emptyList<RegistrationInfo>(),
            "endpoint" to endpoint
        )

        val contextSourceRegistration = ContextSourceRegistration.deserialize(
            payload,
            emptyList()
        ).shouldSucceedAndResult()
        contextSourceRegistration.validate()
            .shouldFailWith {
                it is BadRequestDataException &&
                    it.message == "Invalid URI: "
            }
    }

    @Test
    fun `validate should reject a CSR with an invalid id`() = runTest {
        val payload = mapOf(
            "id" to "invalidId",
            "type" to NGSILD_CSR_TERM,
            "information" to emptyList<RegistrationInfo>(),
            "endpoint" to endpoint
        )

        val contextSourceRegistration = ContextSourceRegistration.deserialize(
            payload,
            emptyList()
        ).shouldSucceedAndResult()
        contextSourceRegistration.validate()
            .shouldFailWith {
                it is BadRequestDataException &&
                    it.message == "Invalid URI: invalidId"
            }
    }

    @Test
    fun `validate should reject a CSR with an invalid idPattern`() = runTest {
        val payload = mapOf(
            "id" to "urn:ngsi-ld:Beehive:1234567890".toUri(),
            "type" to NGSILD_CSR_TERM,
            "information" to listOf(mapOf("entities" to listOf(mapOf("idPattern" to "[", "type" to BEEHIVE_IRI)))),
            "endpoint" to endpoint
        )

        val contextSourceRegistration = ContextSourceRegistration.deserialize(
            payload,
            emptyList()
        ).shouldSucceedAndResult()
        contextSourceRegistration.validate()
            .shouldFail {
                assertInstanceOf<BadRequestDataException>(it)
                assertEquals("Invalid pattern in parameter 'idPattern': [", it.message)
            }
    }

    @Test
    fun `validate should reject a CSR with empty RegistrationInfo`() = runTest {
        val payload = mapOf(
            "id" to "urn:ngsi-ld:Beehive:1234567890".toUri(),
            "information" to listOf(mapOf<String, Any>()),
            "type" to NGSILD_CSR_TERM,
            "endpoint" to endpoint
        )

        val contextSourceRegistration = ContextSourceRegistration.deserialize(
            payload,
            emptyList()
        ).shouldSucceedAndResult()
        contextSourceRegistration.validate()
            .shouldFailWith {
                it is BadRequestDataException &&
                    it.message == "RegistrationInfo should have at least one element"
            }
    }

    @Test
    fun `validate should allow a valid CSR`() = runTest {
        val payload = mapOf(
            "id" to "urn:ngsi-ld:Beehive:1234567890".toUri(),
            "information" to listOf(mapOf("entities" to listOf(mapOf("type" to BEEHIVE_IRI)))),
            "type" to NGSILD_CSR_TERM,
            "endpoint" to endpoint
        )

        val contextSourceRegistration = ContextSourceRegistration.deserialize(
            payload,
            emptyList()
        ).shouldSucceedAndResult()
        contextSourceRegistration.validate()
            .shouldSucceed()
    }

    @Test
    fun `getAttributesMatchingCSFAndEntity should return the matching attributes`() = runTest {
        val entity = expandJsonLdEntity(entityPayload)
        val registrationInfoFilter = CSRFilters(
            ids = setOf(entity.id),
            types = entity.types.toSet()
        )
        val entityInfo = EntityInfo(entity.id, types = entity.types)
        val information = RegistrationInfo(
            entities = listOf(entityInfo),
            propertyNames = listOf(NAME_IRI),
            relationshipNames = listOf(MANAGED_BY_IRI)
        )

        val csr = ContextSourceRegistration(
            endpoint = "http://my:csr".toUri(),
            information = listOf(information)
        )

        val attrs = csr.getAttributesMatchingCSFAndEntity(registrationInfoFilter, entity)
        assertThat(attrs).contains(NAME_IRI, MANAGED_BY_IRI)
    }

    @Test
    fun `getAttributesMatchingCSFAndEntity should not get attributes for non matching registrationInfo`() = runTest {
        val entity = expandJsonLdEntity(entityPayload)

        val registrationInfoFilter = CSRFilters(
            ids = setOf(entity.id),
            types = entity.types.toSet()
        )
        val nonMatchingEntityInfo = EntityInfo(types = listOf(BEEHIVE_IRI))
        val nonMatchingInformation = RegistrationInfo(
            entities = listOf(nonMatchingEntityInfo),
            propertyNames = listOf(NAME_IRI),
            relationshipNames = listOf(MANAGED_BY_IRI)
        )

        val csr = ContextSourceRegistration(
            endpoint = "http://my:csr".toUri(),
            information = listOf(nonMatchingInformation)
        )

        val attrs = csr.getAttributesMatchingCSFAndEntity(registrationInfoFilter, entity)
        assertThat(attrs).doesNotContain(NAME_IRI, MANAGED_BY_IRI)
    }

    @Test
    fun `toSingleEntityInfoCSRList should return a list of csr with one entityInfo each`() = runTest {
        val registrationInformations = listOf(
            RegistrationInfo(
                entities = listOf(
                    EntityInfo(id = "urn:1".toUri(), types = listOf(BEEHIVE_IRI)),
                    EntityInfo(id = "urn:2".toUri(), types = listOf(BEEHIVE_IRI))
                )
            ),
            RegistrationInfo(
                entities = listOf(
                    EntityInfo(id = "urn:3".toUri(), types = listOf(BEEHIVE_IRI)),
                    EntityInfo(id = "urn:4".toUri(), types = listOf(BEEHIVE_IRI))
                )
            )
        )
        val csr = gimmeRawCSR(information = registrationInformations)

        val csrs = csr.toSingleEntityInfoCSRList(CSRFilters())
        assertThat(csrs).hasSize(4)
            .extracting<URI> { it.information[0].entities?.get(0)?.id }
            .contains("urn:1".toUri(), "urn:2".toUri(), "urn:3".toUri(), "urn:4".toUri())
    }

    @Test
    fun `toSingleEntityInfoCSRList should filter the entityInfo`() = runTest {
        val registrationInformations = listOf(
            RegistrationInfo(
                entities = listOf(
                    EntityInfo(id = "urn:1".toUri(), types = listOf(BEEHIVE_IRI)),
                    EntityInfo(id = "urn:2".toUri(), types = listOf(BEEHIVE_IRI))
                )
            ),
            RegistrationInfo(
                entities = listOf(
                    EntityInfo(id = "urn:3".toUri(), types = listOf(BEEHIVE_IRI)),
                    EntityInfo(id = "urn:4".toUri(), types = listOf(BEEHIVE_IRI))
                )
            )
        )
        val csr = gimmeRawCSR(information = registrationInformations)

        val csrs = csr.toSingleEntityInfoCSRList(CSRFilters(ids = setOf("urn:3".toUri())))
        assertThat(csrs).hasSize(1)
            .first()
            .matches { it.information[0].entities?.get(0)?.id == "urn:3".toUri() }
    }

    @Test
    fun `deserialize should parse a CSR payload containing contextSourceInfo`() = runTest {
        val payload = mapOf(
            "id" to "urn:ngsi-ld:Beehive:1234567890".toUri(),
            "endpoint" to endpoint,
            "contextSourceInfo" to listOf(
                mapOf("key" to "Authorization", "value" to "Bearer secret"),
                mapOf("key" to "X-Extra-Header", "value" to "myHeaderValue")
            )
        )

        val csr = ContextSourceRegistration.deserialize(payload, emptyList()).shouldSucceedAndResult()
        assertThat(csr.contextSourceInfo)
            .isNotNull
            .hasSize(2)
            .contains(
                KeyValuePair("Authorization", "Bearer secret"),
                KeyValuePair("X-Extra-Header", "myHeaderValue")
            )
    }

    @Test
    fun `toSingleEntityInfoCSRList should keep registrationInfo without entityInfo`() = runTest {
        val registrationInformations = listOf(
            RegistrationInfo(
                propertyNames = listOf(MANAGED_BY_IRI, NAME_IRI)
            ),
            RegistrationInfo(
                relationshipNames = listOf(MANAGED_BY_IRI)
            ),
            RegistrationInfo(
                propertyNames = listOf(NAME_IRI)
            ),
            RegistrationInfo(
                relationshipNames = listOf(NAME_IRI)
            )
        )
        val csr = gimmeRawCSR(information = registrationInformations)

        val csrs = csr.toSingleEntityInfoCSRList(CSRFilters(attrs = setOf(MANAGED_BY_IRI)))
        assertThat(csrs).hasSize(2)
            .allMatch {
                it.information[0].propertyNames == listOf(MANAGED_BY_IRI, NAME_IRI) ||
                    it.information[0].relationshipNames == listOf(MANAGED_BY_IRI)
            }
    }

    @Test
    fun `isTypeAllowed should allow any type when an information does not declare entities`() {
        val csr = gimmeRawCSR(
            information = listOf(
                RegistrationInfo(entities = listOf(EntityInfo(types = listOf(APIARY_IRI)))),
                RegistrationInfo(propertyNames = listOf(NAME_IRI))
            )
        )

        assertTrue(csr.isTypeAllowed(BEEHIVE_IRI))
    }

    @Test
    fun `isTypeAllowed should only allow the registered types`() {
        val csr = gimmeRawCSR()

        assertTrue(csr.isTypeAllowed(APIARY_IRI))
        assertFalse(csr.isTypeAllowed(BEEHIVE_IRI))
    }

    @Test
    fun `isAttributeAllowed should only allow a type and an attribute declared in the same information`() {
        val csr = gimmeRawCSR(
            information = listOf(
                RegistrationInfo(
                    entities = listOf(EntityInfo(types = listOf(APIARY_IRI))),
                    propertyNames = listOf(NAME_IRI)
                ),
                RegistrationInfo(
                    entities = listOf(EntityInfo(types = listOf(BEEHIVE_IRI))),
                    propertyNames = listOf(TEMPERATURE_IRI)
                )
            )
        )

        assertTrue(csr.isAttributeAllowed(NAME_IRI))
        assertTrue(csr.isAttributeAllowed(TEMPERATURE_IRI))
        assertTrue(csr.isAttributeAllowed(NAME_IRI, APIARY_IRI))
        assertFalse(csr.isAttributeAllowed(TEMPERATURE_IRI, APIARY_IRI))
        assertFalse(csr.isAttributeAllowed(MANAGED_BY_IRI))
    }

    @Test
    fun `isAttributeAllowed should allow any attribute of a registered type when no attribute is declared`() {
        val csr = gimmeRawCSR()

        assertTrue(csr.isAttributeAllowed(TEMPERATURE_IRI, APIARY_IRI))
        assertFalse(csr.isAttributeAllowed(TEMPERATURE_IRI, BEEHIVE_IRI))
    }

    @Test
    fun `validate should reject a CSR whose expiresAt is in the past`() = runTest {
        val csr = gimmeRawCSR().copy(expiresAt = ngsiLdDateTime().minusMinutes(1))

        csr.validate()
            .shouldFailWith {
                it is BadRequestDataException &&
                    it.message == "Member 'expiresAt' must be in the future"
            }
    }

    @Test
    fun `validate should accept a CSR whose expiresAt is in the future`() = runTest {
        val csr = gimmeRawCSR().copy(expiresAt = ngsiLdDateTime().plusDays(1))

        csr.validate().shouldSucceed()
    }

    @Test
    fun `mergeWithFragment should remove expiresAt when it is set to NGSI-LD Null`() = runTest {
        val csr = gimmeRawCSR().copy(expiresAt = ngsiLdDateTime().plusDays(1))

        csr.mergeWithFragment(mapOf(NGSILD_EXPIRES_AT_TERM to NGSILD_NULL), APIC_COMPOUND_CONTEXTS)
            .shouldSucceedWith {
                assertNull(it.expiresAt)
                assertEquals(csr.endpoint, it.endpoint)
            }
    }

    @Test
    fun `mergeWithFragment should replace expiresAt when a new date is provided`() = runTest {
        val csr = gimmeRawCSR().copy(expiresAt = ngsiLdDateTime().plusDays(1))
        val newExpiresAt = ngsiLdDateTime().plusDays(10)

        csr.mergeWithFragment(mapOf(NGSILD_EXPIRES_AT_TERM to newExpiresAt.toString()), APIC_COMPOUND_CONTEXTS)
            .shouldSucceedWith {
                assertTrue(newExpiresAt.isEqual(it.expiresAt))
            }
    }

    @Test
    fun `validate should reject a CSR without information`() = runTest {
        val csr = gimmeRawCSR(information = emptyList())

        csr.validate()
            .shouldFailWith {
                it is BadRequestDataException &&
                    it.message == "Member 'information' must contain at least one element"
            }
    }

    @Test
    fun `mergeWithFragment should reject a fragment removing the id`() = runTest {
        val csr = gimmeRawCSR()

        csr.mergeWithFragment(mapOf(NGSILD_ID_TERM to NGSILD_NULL), APIC_COMPOUND_CONTEXTS)
            .shouldFailWith {
                it is BadRequestDataException &&
                    it.message == "The id of context source registration ${csr.id} cannot be modified"
            }
    }

    @Test
    fun `mergeWithFragment should reject a fragment changing the id`() = runTest {
        val csr = gimmeRawCSR()

        csr.mergeWithFragment(
            mapOf(NGSILD_ID_TERM to "urn:ngsi-ld:ContextSourceRegistration:other"),
            APIC_COMPOUND_CONTEXTS
        ).shouldFailWith { it is BadRequestDataException }
    }

    @Test
    fun `mergeWithFragment should accept a fragment containing the same id`() = runTest {
        val csr = gimmeRawCSR()

        csr.mergeWithFragment(mapOf(NGSILD_ID_TERM to csr.id.toString()), APIC_COMPOUND_CONTEXTS)
            .shouldSucceedWith { assertEquals(csr.id, it.id) }
    }

    @Test
    fun `mergeWithFragment should make the CSR invalid when information is removed`() = runTest {
        val csr = gimmeRawCSR()

        csr.mergeWithFragment(mapOf("information" to NGSILD_NULL), APIC_COMPOUND_CONTEXTS)
            .shouldSucceedWith {
                it.validate().shouldFail { error -> assertInstanceOf<BadRequestDataException>(error) }
            }
    }

    @Test
    fun `serialize should keep expiresAt when sysAttrs are not asked`() {
        val csr = gimmeRawCSR().copy(expiresAt = ngsiLdDateTime().plusDays(1))

        val serializedCSR = csr.serialize(APIC_COMPOUND_CONTEXTS, includeSysAttrs = false).deserializeAsMap()

        assertTrue(serializedCSR.containsKey(NGSILD_EXPIRES_AT_TERM))
        assertFalse(serializedCSR.containsKey("createdAt"))
    }
}
