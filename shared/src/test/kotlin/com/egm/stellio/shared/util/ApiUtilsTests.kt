package com.egm.stellio.shared.util

import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.InvalidRequestException
import com.egm.stellio.shared.model.LdContextNotAvailableException
import com.egm.stellio.shared.queryparameter.OptionsValue.TEMPORAL_VALUES
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.web.CustomWebFilter
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.fail
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.web.reactive.server.WebTestClient
import java.util.Optional

@ActiveProfiles("test")
class ApiUtilsTests {
    private val webClient = WebTestClient.bindToController(MockkedHandler()).webFilter<WebTestClient.ControllerSpec>(
        CustomWebFilter()
    ).build()

    private val applicationProperties = mockk<ApplicationProperties> {
        every { contexts.core } returns "http://stellio.test/jsonld-contexts/ngsi-ld-core-context-v1.9.jsonld"
    }

    @Test
    fun `checkContentType should succeed if entity is compliant with the Content-Type header`() {
        val compactedEntity = """
            {
                "id": "urn:Entity:1",
                "type": "Entity"
            }
        """.trimIndent()
            .deserializeAsMap()

        compactedEntity.checkContentType(HttpHeaders().apply { contentType = MediaType.APPLICATION_JSON })
            .shouldSucceed()
    }

    @Test
    fun `checkContentType should fail if entity contains a context and Content-Type header is JSON`() {
        val compactedEntity = """
            {
                "id": "urn:Entity:1",
                "type": "Entity",
                "@context": "$APIC_CONTEXT"
            }
        """.trimIndent()
            .deserializeAsMap()

        compactedEntity.checkContentType(HttpHeaders().apply { contentType = MediaType.APPLICATION_JSON })
            .shouldFailWith {
                it is BadRequestDataException
            }
    }

    @Test
    fun `checkContentType should fail if entity does not contain context and Content-Type header is JSON-LD`() {
        val compactedEntity = """
            {
                "id": "urn:Entity:1",
                "type": "Entity"
            }
        """.trimIndent()
            .deserializeAsMap()

        compactedEntity.checkContentType(HttpHeaders().apply { contentType = JSON_LD_MEDIA_TYPE })
            .shouldFailWith {
                it is BadRequestDataException
            }
    }

    @Test
    fun `checkLinkHeader should return the Link header if present and Content-Type is not JSON-LD`() {
        val httpHeaders = HttpHeaders().apply {
            contentType = MediaType.APPLICATION_JSON
            set(HttpHeaders.LINK, APIC_HEADER_LINK)
        }

        checkLinkHeader(httpHeaders).shouldSucceedWith {
            assertEquals(APIC_COMPOUND_CONTEXT, it)
        }
    }

    @Test
    fun `checkLinkHeader should return null if the Link header is not present and Content-Type is not JSON-LD`() {
        val httpHeaders = HttpHeaders().apply {
            contentType = MediaType.APPLICATION_JSON
        }

        checkLinkHeader(httpHeaders).shouldSucceedWith {
            assertNull(it)
        }
    }

    @Test
    fun `checkLinkHeader should fail if the Link header is present and Content-Type is JSON-LD`() {
        val httpHeaders = HttpHeaders().apply {
            contentType = JSON_LD_MEDIA_TYPE
            set(HttpHeaders.LINK, APIC_HEADER_LINK)
        }

        checkLinkHeader(httpHeaders).shouldFailWith {
            it is BadRequestDataException
        }
    }

    @Test
    fun `addCoreContextIfMissingSafe should return the core context if no contexts are provided`() {
        addCoreContextIfMissingSafe(emptyList(), applicationProperties.contexts.core)
            .shouldSucceedWith {
                assertEquals(listOf(applicationProperties.contexts.core), it)
            }
    }

    @Test
    fun `addCoreContextIfMissingSafe should fail if the provided context is not available`() {
        addCoreContextIfMissingSafe(listOf("http://non.existent/context.jsonld"), applicationProperties.contexts.core)
            .shouldFailWith {
                it is LdContextNotAvailableException
            }
    }

    @Test
    fun `hasValueInOptionsParam should not find a value when there is no options query param`() {
        val result = hasValueInOptionsParam(Optional.empty(), TEMPORAL_VALUES).shouldSucceedAndResult()
        assertFalse(result)
    }

    @Test
    fun `hasValueInOptionsParam should return an exception when given an invalid options query param`() {
        hasValueInOptionsParam(Optional.of("one"), TEMPORAL_VALUES).shouldFail {
            assertInstanceOf(InvalidRequestException::class.java, it)
            assertEquals("'one' is not a valid value for the options query parameter", it.message)
        }
    }

    @Test
    fun `hasValueInOptionsParam should return an exception when given invalid multi value options`() {
        hasValueInOptionsParam(Optional.of("one,two"), TEMPORAL_VALUES).shouldFail {
            assertInstanceOf(InvalidRequestException::class.java, it)
            assertEquals("'one' is not a valid value for the options query parameter", it.message)
        }
    }

    @Test
    fun `hasValueInOptionsParam should find a value when it is in a single value options query param`() {
        val result = hasValueInOptionsParam(Optional.of("temporalValues"), TEMPORAL_VALUES).shouldSucceedAndResult()
        assertTrue(result)
    }

    @Test
    fun `hasValueInOptionsParam should return an exception for at least one invalid options value`() {
        hasValueInOptionsParam(Optional.of("one,temporalValues"), TEMPORAL_VALUES).shouldFail {
            assertInstanceOf(InvalidRequestException::class.java, it)
            assertEquals("'one' is not a valid value for the options query parameter", it.message)
        }
    }

    @Test
    fun `parseAttrsParameter should return an empty list when no attrs param is provided`() {
        assertTrue(parseAttrsParameter(null, emptyList()).shouldSucceedAndResult().isEmpty())
    }

    @Test
    fun `parseAttrsParameter should return a singleton list when one attrs param is provided`() {
        assertEquals(
            1,
            parseAttrsParameter("attr1", NGSILD_TEST_CORE_CONTEXTS).shouldSucceedAndResult().size
        )
    }

    @Test
    fun `parseAttrsParameter should return a list with two elements when two attrs params are provided`() {
        assertEquals(
            2,
            parseAttrsParameter("attr1, attr2", NGSILD_TEST_CORE_CONTEXTS).shouldSucceedAndResult().size
        )
    }

    @Test
    fun `parseAttrsParameter should return a BadRequestData error when attrs contains a core member`() {
        parseAttrsParameter("id", NGSILD_TEST_CORE_CONTEXTS).shouldFailWith {
            it is BadRequestDataException &&
                it.message == "Entity core members cannot be present in 'attrs' parameter"
        }
    }

    @Test
    fun `POST should return 411 when Content-Length is null`() {
        webClient.post()
            .uri("/router/mockkedroute")
            .header(HttpHeaders.CONTENT_TYPE, "application/json")
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.LENGTH_REQUIRED)
            .expectBody().isEmpty
    }

    @Test
    fun `POST should support Mime-type with parameters`() {
        webClient.post()
            .uri("/router/mockkedroute")
            .header(HttpHeaders.CONTENT_TYPE, "application/ld+json;charset=UTF-8")
            .bodyValue("Some body")
            .exchange()
            .expectStatus().isCreated
    }

    @Test
    fun `getContextFromLinkHeader should extract a @context from a valid Link header`() = runTest {
        getContextFromLinkHeader(listOf(APIC_HEADER_LINK)).shouldSucceedWith {
            assertNotNull(it)
            assertEquals(APIC_COMPOUND_CONTEXT, it)
        }
    }

    @Test
    fun `getContextFromLinkHeader should return a null @context when no Link header is provided`() = runTest {
        getContextFromLinkHeader(emptyList()).shouldSucceedWith {
            assertNull(it)
        }
    }

    @Test
    fun `getContextFromLinkHeader should fail when the @context in the Link header is invalid`() = runTest {
        getContextFromLinkHeader(APIC_COMPOUND_CONTEXTS).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "Link header is badly formed: $APIC_COMPOUND_CONTEXT",
                it.message
            )
        }
    }

    @Test
    fun `getContextFromLinkHeaderOrDefault should return the default @context when none is provided`() = runTest {
        val httpHeaders = HttpHeaders()
        getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).shouldSucceedWith {
            assertEquals(listOf(applicationProperties.contexts.core), it)
        }
    }

    @Test
    fun `checkAndGetContext should get a single @context from a JSON-LD input`() = runTest {
        val httpHeaders = HttpHeaders().apply {
            set("Content-Type", "application/ld+json")
        }
        val jsonLdInput = mapOf(
            "id" to "urn:ngsi-ld:Building:farm001",
            "type" to "Building",
            "@context" to NGSILD_TEST_CORE_CONTEXT
        )

        checkAndGetContext(httpHeaders, jsonLdInput, applicationProperties.contexts.core).shouldSucceedWith {
            assertEquals(1, it.size)
            assertEquals(NGSILD_TEST_CORE_CONTEXT, it[0])
        }
    }

    @Test
    fun `checkAndGetContext should get a list of @context from a JSON-LD input`() = runTest {
        val httpHeaders = HttpHeaders().apply {
            set("Content-Type", "application/ld+json")
        }
        val jsonLdInput = mapOf(
            "id" to "urn:ngsi-ld:Building:farm001",
            "type" to "Building",
            "@context" to listOf(
                "https://fiware.github.io/data-models/context.jsonld",
                "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.7.jsonld"
            )
        )

        checkAndGetContext(httpHeaders, jsonLdInput, applicationProperties.contexts.core).shouldSucceedWith {
            assertEquals(2, it.size)
            assertTrue(
                it.containsAll(
                    listOf(
                        "https://fiware.github.io/data-models/context.jsonld",
                        "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.7.jsonld"
                    )
                )
            )
        }
    }

    @Test
    fun `checkAndGetContext should throw an exception when a JSON-LD input has no @context`() = runTest {
        val httpHeaders = HttpHeaders().apply {
            set("Content-Type", "application/ld+json")
        }
        val jsonLdInput = mapOf(
            "id" to "urn:ngsi-ld:Building:farm001",
            "type" to "Building"
        )

        checkAndGetContext(httpHeaders, jsonLdInput, applicationProperties.contexts.core).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "Request payload must contain @context term for a request having an application/ld+json content type",
                it.message
            )
        }
    }

    @Test
    fun `extractContexts should find a JSON-LD @context in an input map`() {
        val input = mapOf(
            "id" to "urn:ngsi-ld:Entity:1",
            "@context" to "https://some.context"
        )

        assertEquals(listOf("https://some.context"), input.extractContexts())
    }

    @Test
    fun `extractContexts should find a list of JSON-LD @contexts in an input map`() {
        val input = mapOf(
            "id" to "urn:ngsi-ld:Entity:1",
            "@context" to listOf("https://some.context", "https://some.context.2")
        )

        assertEquals(listOf("https://some.context", "https://some.context.2"), input.extractContexts())
    }

    @Test
    fun `extractContexts should return an empty list when no @context is in the input map`() {
        val input = mapOf(
            "id" to "urn:ngsi-ld:Entity:1"
        )

        assertEquals(emptyList<String>(), input.extractContexts())
    }

    @Test
    fun `addCoreContextIfMissing should return the core context when the list of contexts is empty`() {
        val contexts = addCoreContextIfMissing(emptyList(), applicationProperties.contexts.core)
        assertEquals(1, contexts.size)
        assertEquals(listOf(applicationProperties.contexts.core), contexts)
    }

    @Test
    fun `addCoreContextIfMissing should move the core context to last position when not last`() {
        val contexts = addCoreContextIfMissing(
            listOf(applicationProperties.contexts.core).plus(APIC_COMPOUND_CONTEXTS),
            applicationProperties.contexts.core
        )
        assertEquals(2, contexts.size)
        assertEquals(APIC_COMPOUND_CONTEXTS.plus(applicationProperties.contexts.core), contexts)
    }

    @Test
    fun `addCoreContextIfMissing should add the core context at last position if not in the list`() {
        val contexts = addCoreContextIfMissing(listOf(APIC_CONTEXT), applicationProperties.contexts.core)
        assertEquals(2, contexts.size)
        assertEquals(listOf(APIC_CONTEXT, applicationProperties.contexts.core), contexts)
    }

    @Test
    fun `addCoreContextIfMissing should not add the core context if resolvable from provided contexts`() {
        val contexts = addCoreContextIfMissing(
            listOf("https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.4.jsonld"),
            applicationProperties.contexts.core
        )
        assertEquals(1, contexts.size)
        assertEquals(listOf("https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.4.jsonld"), contexts)
    }

    @Test
    fun `expandTypeSelection should parse and expand entity type selection query`() {
        val query = "(TypeA|TypeB);(TypeC,TypeD)"
        val defaultExpand = "https://uri.etsi.org/ngsi-ld/default-context/"
        val expandedQuery = expandTypeSelection(query, NGSILD_TEST_CORE_CONTEXTS)
        val expectedExpandTypeSelection =
            "(${defaultExpand}TypeA|${defaultExpand}TypeB);(${defaultExpand}TypeC,${defaultExpand}TypeD)"
        assertEquals(expectedExpandTypeSelection, expandedQuery)
    }

    @Test
    fun `parseTimeParameter should parse a conform datetime parameter`() {
        val parseResult = "2023-10-16T16:18:00Z".parseTimeParameter("Invalid date time")
        parseResult.onLeft {
            fail("it should have parsed the date time")
        }
    }

    @Test
    fun `parseTimeParameter should return an error when datetime parameter is not conform`() {
        val parseResult = "16/10/2023".parseTimeParameter("Invalid date time")
        parseResult.fold(
            { assertEquals("Invalid date time", it) }
        ) {
            fail("it should not have parsed the date time")
        }
    }

    @Test
    fun `validateIdPattern should validate a correct idPattern`() {
        val validationResult = validateIdPattern("urn:ngsi-ld:Entity:*")
        validationResult.onLeft {
            fail("it should have parsed the date time")
        }
    }

    @Test
    fun `validateIdPattern should not validate an incorrect idPattern`() {
        val validationResult = validateIdPattern("(?x)urn:ngsi-ld:Entity:{*}2")
        validationResult.fold(
            {
                assertThat(it.message).startsWith("Invalid pattern in parameter 'idPattern':")
            },
            { fail("it should not have validated the idPattern") }
        )
    }

    @Test
    fun `parseTypeSelection should accept a missing type selection`() {
        parseTypeSelection(null, NGSILD_TEST_CORE_CONTEXTS).shouldSucceedWith { assertNull(it) }
    }

    @Test
    fun `parseTypeSelection should return a BadRequestData error when type selection is invalid`() {
        parseTypeSelection("(BeeHive", NGSILD_TEST_CORE_CONTEXTS).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals("Invalid type selection: '(BeeHive'", it.message)
        }
    }

    @Test
    fun `getApplicable should return the matched media type without its parameters`() {
        listOf(MediaType.parseMediaType("application/geo+json;q=0.9")).getApplicable()
            .shouldSucceedWith { assertEquals(GEO_JSON_MEDIA_TYPE, it) }
    }
}
