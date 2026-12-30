package com.egm.stellio.search.entity.web

import arrow.core.left
import arrow.core.right
import com.egm.stellio.search.common.config.SearchProperties
import com.egm.stellio.search.csr.CsrUtils.gimmeRawCSR
import com.egm.stellio.search.csr.model.MiscellaneousWarning
import com.egm.stellio.search.csr.model.NGSILDWarning
import com.egm.stellio.search.csr.service.DistributedEntityConsumptionService
import com.egm.stellio.search.csr.service.DistributedEntityProvisionService
import com.egm.stellio.search.entity.model.EMPTY_UPDATE_RESULT
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.model.NotUpdatedDetails
import com.egm.stellio.search.entity.model.UpdateResult
import com.egm.stellio.search.entity.service.EntityQueryService
import com.egm.stellio.search.entity.service.EntityService
import com.egm.stellio.search.entity.service.LinkedEntityService
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.config.FirewallConfig
import com.egm.stellio.shared.model.AccessDeniedException
import com.egm.stellio.shared.model.AlreadyExistsException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.CompactedEntity
import com.egm.stellio.shared.model.ConflictException
import com.egm.stellio.shared.model.ErrorType
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.InternalErrorException
import com.egm.stellio.shared.model.JSONLD_ID_KW
import com.egm.stellio.shared.model.JSONLD_TYPE_KW
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.model.NGSILD_CREATED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_DATASET_ID_IRI
import com.egm.stellio.shared.model.NGSILD_DATE_TIME_TYPE
import com.egm.stellio.shared.model.NGSILD_DATE_TYPE
import com.egm.stellio.shared.model.NGSILD_MODIFIED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_PROPERTY_TYPE
import com.egm.stellio.shared.model.NGSILD_PROPERTY_VALUE
import com.egm.stellio.shared.model.NGSILD_RELATIONSHIP_OBJECT
import com.egm.stellio.shared.model.NGSILD_RELATIONSHIP_TYPE
import com.egm.stellio.shared.model.NGSILD_TIME_TYPE
import com.egm.stellio.shared.model.NgsiLdEntity
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.queryparameter.LinkedEntityQuery.Companion.JoinType
import com.egm.stellio.shared.queryparameter.PaginationQuery
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIARY_TERM
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXT
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.APIC_HEADER_LINK
import com.egm.stellio.shared.util.AQUAC_HEADER_LINK
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.BEEHIVE_TERM
import com.egm.stellio.shared.util.ErrorMessages.Entity.attributeNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.Entity.entityNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.Entity.entityOrAttrsNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.HttpRequest.UNKNOWN_PATH_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.FLAT_JOIN_NOT_ALLOWED_ON_ATTRIBUTE_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.ORDER_BY_WITH_MATCHING_CSR_MESSAGE
import com.egm.stellio.shared.util.INCOMING_IRI
import com.egm.stellio.shared.util.INCOMING_TERM
import com.egm.stellio.shared.util.JSON_LD_MEDIA_TYPE
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.MOCK_USER_SUB
import com.egm.stellio.shared.util.RESULTS_COUNT_HEADER
import com.egm.stellio.shared.util.TEMPERATURE_IRI
import com.egm.stellio.shared.util.TEMPERATURE_TERM
import com.egm.stellio.shared.util.buildContextLinkHeader
import com.egm.stellio.shared.util.expandJsonLdEntity
import com.egm.stellio.shared.util.loadAndExpandSampleData
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.mapper
import com.egm.stellio.shared.util.toUri
import com.ninjasquad.springmockk.MockkBean
import io.mockk.called
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockkClass
import io.mockk.slot
import io.mockk.verify
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest
import org.springframework.context.annotation.Import
import org.springframework.core.io.ClassPathResource
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ProblemDetail
import org.springframework.http.ResponseEntity
import org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.csrf
import org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.mockJwt
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.json.JsonCompareMode
import org.springframework.test.web.reactive.server.WebTestClient
import tools.jackson.module.kotlin.readValue
import java.lang.reflect.UndeclaredThrowableException
import java.time.Instant
import java.time.LocalDate
import java.time.LocalTime
import java.time.ZoneOffset
import java.time.ZonedDateTime

@ActiveProfiles("test")
@WebFluxTest(EntityHandler::class)
@Import(FirewallConfig::class)
@EnableConfigurationProperties(ApplicationProperties::class, SearchProperties::class)
class EntityHandlerTests {

    @Autowired
    private lateinit var webClient: WebTestClient

    @Autowired
    private lateinit var applicationProperties: ApplicationProperties

    @MockkBean
    private lateinit var entityService: EntityService

    @MockkBean
    private lateinit var entityQueryService: EntityQueryService

    @MockkBean
    private lateinit var distributedEntityConsumptionService: DistributedEntityConsumptionService

    @MockkBean
    private lateinit var distributedEntityProvisionService: DistributedEntityProvisionService

    @MockkBean(relaxed = true)
    private lateinit var linkedEntityService: LinkedEntityService

    @BeforeAll
    fun configureWebClientDefaults() {
        webClient = webClient.mutate()
            .apply(mockJwt().jwt { it.subject(MOCK_USER_SUB) })
            .apply(csrf())
            .defaultHeaders {
                it.accept = listOf(JSON_LD_MEDIA_TYPE)
                it.contentType = JSON_LD_MEDIA_TYPE
            }
            .build()
    }

    @BeforeEach
    fun mockNoCSR() {
        coEvery {
            distributedEntityConsumptionService
                .distributeRetrieveEntityOperation(any(), any(), any(), any())
        } returns (emptyList<NGSILDWarning>() to emptyList())
        coEvery {
            distributedEntityConsumptionService
                .distributeQueryEntitiesOperation(any(), any(), any())
        } returns Triple(emptyList(), emptyList(), emptyList())
        val capturedExpandedEntity = slot<ExpandedEntity>()
        coEvery {
            distributedEntityProvisionService
                .distributeCreateEntity(capture(capturedExpandedEntity), any())
        } answers { BatchOperationResult() to capturedExpandedEntity.captured }
        coEvery {
            distributedEntityProvisionService
                .distributeDeleteEntity(any(), any())
        } answers { BatchOperationResult() }
        coEvery {
            distributedEntityProvisionService
                .distributeReplaceEntity(capture(capturedExpandedEntity), any(), any())
        } answers { BatchOperationResult() to capturedExpandedEntity.captured }
        coEvery {
            distributedEntityProvisionService.distributePurgeEntities(any(), any(), any())
        } answers { BatchOperationResult().right() }
    }

    private val beehiveId = "urn:ngsi-ld:BeeHive:TESTC".toUri()
    private val fishNumberAttribute = "https://ontology.eglobalmark.com/aquac#fishNumber"
    private val fishSizeAttribute = "https://ontology.eglobalmark.com/aquac#fishSize"

    @Test
    fun `create entity should return a 201 if JSON-LD payload is correct`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val breedingServiceId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.createEntity(any<NgsiLdEntity>(), any())
        } returns Unit.right()

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isCreated
            .expectHeader().valueEquals("Location", "/ngsi-ld/v1/entities/$breedingServiceId")

        coVerify {
            entityService.createEntity(
                match<NgsiLdEntity> {
                    it.id == breedingServiceId
                },
                any()
            )
        }
    }

    @Test
    fun `create entity should accept a concise body`() {
        val conciseBody = """
            {
                "id": "urn:ngsi-ld:Beehive:concise01",
                "type": "Beehive",
                "temperature": {
                    "value": 25.0
                }
            }
        """.trimIndent()

        coEvery {
            entityService.createEntity(any(), any())
        } returns Unit.right()

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .contentType(MediaType.APPLICATION_JSON)
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .bodyValue(conciseBody)
            .exchange()
            .expectStatus().isCreated

        coVerify {
            entityService.createEntity(
                match { it.id == "urn:ngsi-ld:Beehive:concise01".toUri() },
                any()
            )
        }
    }

    @Test
    fun `create entity should return a 409 if the entity already exists`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")

        coEvery {
            entityService.createEntity(any(), any())
        } returns AlreadyExistsException("Already Exists").left()

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(409)
            .expectBody().json(
                """
                    {
                      "type": "https://uri.etsi.org/ngsi-ld/errors/AlreadyExists",
                      "title": "Already Exists"
                    }
                """.trimIndent()
            )
    }

    @Test
    fun `create entity should return a 500 error if there is an internal server error`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")

        coEvery {
            entityService.createEntity(any<NgsiLdEntity>(), any())
        } throws InternalErrorException("Internal Server Exception")

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(500)
            .expectBody().json(
                """
                    {
                      "type": "https://uri.etsi.org/ngsi-ld/errors/InternalError",
                      "title": "Internal Server Exception"
                    }
                    """
            )
    }

    @Test
    fun `create entity should return a 400 if JSON-LD payload is not correct`() {
        val jsonLdFile = ClassPathResource("/ngsild/beehive_missing_context.jsonld")

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isBadRequest
    }

    @Test
    fun `create entity should return a 400 if entity is not NGSI-LD valid`() {
        val entityWithoutId =
            """
            {
                "type": "Beehive"
            }
            """.trimIndent()

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .bodyValue(entityWithoutId)
            .exchange()
            .expectStatus().isBadRequest
    }

    @Test
    fun `create entity should return a 400 if entity does not have an type`() {
        val entityWithoutType =
            """
            {
                "id": "urn:ngsi-ld:Beehive:9876"
            }
            """.trimIndent()

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .bodyValue(entityWithoutType)
            .exchange()
            .expectStatus().isBadRequest
    }

    @Test
    fun `create entity should return a 400 if creation unexpectedly fails`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")

        // reproduce the runtime behavior where the raised exception is wrapped in an UndeclaredThrowableException
        coEvery {
            entityService.createEntity(any<NgsiLdEntity>(), any())
        } throws UndeclaredThrowableException(BadRequestDataException("Target entity does not exist"))

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "Target entity does not exist"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `create entity should return a 403 if user is not allowed to create entities`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")

        coEvery {
            entityService.createEntity(any(), any())
        } returns AccessDeniedException("User forbidden to create entities").left()

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                    "title": "User forbidden to create entities"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `create entity should return a 400 if it contains an invalid query parameter`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")

        webClient.post()
            .uri("/ngsi-ld/v1/entities?invalid=invalid")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/InvalidRequest",
                    "title": "The ['invalid'] parameters are not allowed on this endpoint. Accepted query parameters are 'local'. "
                }
                """.trimIndent()
            )
    }

    @Test
    fun `create entity should return a 501 if it contains a not implemented query parameter`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")

        webClient.post()
            .uri("/ngsi-ld/v1/entities?Via=true")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(501)
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/NotImplemented",
                    "title": "The ['Via'] parameters have not been implemented yet. Accepted query parameters are 'local'. "
                }
                """.trimIndent()
            )
    }

    @Test
    fun `create entity should return a 207 if some contextSources failed`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val capturedExpandedEntity = slot<ExpandedEntity>()

        val error = BatchEntityError(
            entityId = "urn:ngsi-ld:BreedingService:0214".toUri(),
            error = ConflictException("error").toProblemDetail(),
            registrationId = "id:2".toUri()
        )
        val firstResult = BatchOperationResult(
            mutableListOf("id:1".toUri()),
            mutableListOf(error)
        )
        coEvery {
            distributedEntityProvisionService
                .distributeCreateEntity(capture(capturedExpandedEntity), any())
        } answers {
            firstResult to capturedExpandedEntity.captured
        }
        coEvery {
            entityService.createEntity(any(), any())
        } returns AccessDeniedException("User forbidden to create entities").left()

        val expectedJson = """
                {
                    "success": ["id:1"],
                    "errors":[
                        {
                            "entityId":"urn:ngsi-ld:BreedingService:0214",
                            "error":{
                                "type": "https://uri.etsi.org/ngsi-ld/errors/Conflict",
                                "title": "error"
                            },
                            "registrationId": "id:2"
                        },
                        {
                            "entityId":"urn:ngsi-ld:BreedingService:0214",
                            "error":{
                                "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                                "title": "User forbidden to create entities"
                            },
                            "registrationId":null
                        }
                    ]
                }
        """.trimIndent()

        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(207)
            .expectBody().json(expectedJson)
    }

    @Test
    fun `create entity should return a 409 if a context source containing all the information returned a conflict`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val capturedExpandedEntity = slot<ExpandedEntity>()

        val error = BatchEntityError(
            entityId = "entity:1".toUri(),
            error = ConflictException("my test message").toProblemDetail(),
            registrationId = "i:2".toUri()
        )
        val result = BatchOperationResult(
            mutableListOf(),
            mutableListOf(error)
        )
        coEvery {
            distributedEntityProvisionService
                .distributeCreateEntity(capture(capturedExpandedEntity), any())
        } answers {
            result to null
        }
        webClient.post()
            .uri("/ngsi-ld/v1/entities")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(409)
            .expectBody().json(
                """
                {
                    "type": "${ErrorType.CONFLICT.type}",
                    "title": "my test message"
                }
                """.trimIndent()
            )
    }

    fun initializeRetrieveEntityMocks() {
        val compactedEntity = slot<CompactedEntity>()

        coEvery {
            linkedEntityService.processLinkedEntities(capture(compactedEntity), any(), any())
        } answers {
            (listOf(compactedEntity.captured) to emptyList<NGSILDWarning>()).right()
        }
    }

    @Test
    fun `get entity by id should return 200 when entity exists`() = runTest {
        initializeRetrieveEntityMocks()
        coEvery {
            entityQueryService.queryEntity(any())
        } returns ExpandedEntity(loadSampleData("beehive_expanded.jsonld").deserializeAsMap()).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
    }

    @Test
    fun `get entity by id should return 404 if the entity does not have the requested type`() = runTest {
        initializeRetrieveEntityMocks()
        coEvery {
            entityQueryService.queryEntity(any())
        } returns ExpandedEntity(loadSampleData("beehive_expanded.jsonld").deserializeAsMap()).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?type=$APIARY_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                {
                  "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                  "title": "${entityNotFoundMessage(beehiveId.toString())}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should return 200 if the entity has the requested type`() = runTest {
        initializeRetrieveEntityMocks()
        coEvery {
            entityQueryService.queryEntity(any())
        } returns ExpandedEntity(loadSampleData("beehive_expanded.jsonld").deserializeAsMap()).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?type=$BEEHIVE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isOk
    }

    @Test
    fun `get entity by id should return an array when join is flat and no linked entity is found`() = runTest {
        initializeRetrieveEntityMocks()
        coEvery {
            entityQueryService.queryEntity(any())
        } returns ExpandedEntity(loadSampleData("beehive_expanded.jsonld").deserializeAsMap()).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?join=flat")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .jsonPath("$").isArray
            .jsonPath("$.length()").isEqualTo(1)
            .jsonPath("$[0].id").isEqualTo(beehiveId.toString())
    }

    @Test
    fun `get entity by id should correctly serialize temporal properties`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                NGSILD_CREATED_AT_IRI to
                    mapOf(
                        "@type" to NGSILD_DATE_TIME_TYPE,
                        "@value" to Instant.parse("2015-10-18T11:20:30.000001Z").atZone(ZoneOffset.UTC)
                    ),
                "@id" to beehiveId.toString(),
                "@type" to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?options=sysAttrs")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "createdAt": "2015-10-18T11:20:30.000001Z",
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly filter the asked attributes`() = runTest {
        initializeRetrieveEntityMocks()
        val entity = """
            {
                "id": "$beehiveId",
                "type": "Beehive",
                "attr1": {
                    "type": "Property",
                    "value": "some value 1"
                },
                "attr2": {
                    "type": "Property",
                    "value": "some value 2"
                },
                "@context" : [
                     "http://stellio.test/jsonld-contexts/apic-compound.jsonld"
                ]
            }
        """.trimIndent()
        val expandedEntity = expandJsonLdEntity(entity)

        coEvery { entityQueryService.queryEntity(any()) } returns expandedEntity.right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?attrs=attr2")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .jsonPath("$.attr1").doesNotExist()
            .jsonPath("$.attr2").isNotEmpty
    }

    @Test
    fun `get entity by id should correctly return the simplified representation of an entity`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "@id" to beehiveId.toString(),
                "@type" to listOf("Beehive"),
                "https://uri.etsi.org/ngsi-ld/default-context/prop1" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to NGSILD_PROPERTY_TYPE.uri,
                        NGSILD_PROPERTY_VALUE to mapOf(
                            JSONLD_VALUE_KW to "some value"
                        )
                    )
                ),
                "https://uri.etsi.org/ngsi-ld/default-context/rel1" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to NGSILD_RELATIONSHIP_TYPE.uri,
                        NGSILD_RELATIONSHIP_OBJECT to mapOf(
                            JSONLD_ID_KW to "urn:ngsi-ld:Entity:1234"
                        )
                    )
                )
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?options=keyValues")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .json(
                """
                {
                    "id": "$beehiveId",
                    "type": "Beehive",
                    "prop1": "some value",
                    "rel1": "urn:ngsi-ld:Entity:1234",
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly return the concise representation of an entity`() = runTest {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns loadAndExpandSampleData().right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?format=concise")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .json(
                """
                {
                    "id": "urn:ngsi-ld:BeeHive:TESTC",
                    "type": "BeeHive",
                    "name": "ParisBeehive12",
                    "dateOfFirstBee": {
                        "type": "DateTime",
                        "@value": "2018-12-04T12:00:00.00Z"
                    },
                    "incoming": {
                        "value": 1543,
                        "observedAt": "2020-01-24T14:01:22.066Z",
                        "observedBy": {
                            "object": "urn:ngsi-ld:Sensor:IncomingSensor"
                        }
                    },
                    "connectsTo": {
                        "object": "urn:ngsi-ld:Beekeeper:Pascal"
                    },
                    "@context": "http://stellio.test/jsonld-contexts/apic-compound.jsonld"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly return the representation asked in the format parameter`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "@id" to beehiveId.toString(),
                "@type" to listOf("Beehive"),
                "https://uri.etsi.org/ngsi-ld/default-context/prop1" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to NGSILD_PROPERTY_TYPE.uri,
                        NGSILD_PROPERTY_VALUE to mapOf(
                            JSONLD_VALUE_KW to "some value"
                        )
                    )
                ),
                "https://uri.etsi.org/ngsi-ld/default-context/rel1" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to NGSILD_RELATIONSHIP_TYPE.uri,
                        NGSILD_RELATIONSHIP_OBJECT to mapOf(
                            JSONLD_ID_KW to "urn:ngsi-ld:Entity:1234"
                        )
                    )
                )
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?format=keyValues&options=normalized")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .json(
                """
                {
                    "id": "$beehiveId",
                    "type": "Beehive",
                    "prop1": "some value",
                    "rel1": "urn:ngsi-ld:Entity:1234",
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should return 404 if the entity has none of the requested attributes`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "@id" to beehiveId.toString(),
                "@type" to listOf(BEEHIVE_IRI)
            )
        ).right()

        val expectedMessage = entityOrAttrsNotFoundMessage(
            beehiveId,
            setOf("https://uri.etsi.org/ngsi-ld/default-context/attr2")
        )
        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?attrs=attr2")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                    "title": "$expectedMessage"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should not include temporal properties if optional query param sysAttrs is not present`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "@id" to beehiveId.toString(),
                "@type" to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json("""{"@context":"${applicationProperties.contexts.core}"}""")
            .jsonPath("$.createdAt").doesNotExist()
            .jsonPath("$.modifiedAt").doesNotExist()
    }

    @Test
    fun `get entity by id should correctly serialize properties of type DateTime and display sysAttrs asked`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                NGSILD_CREATED_AT_IRI to
                    mapOf(
                        "@type" to NGSILD_DATE_TIME_TYPE,
                        "@value" to Instant.parse("2015-10-18T11:20:30.000001Z").atZone(ZoneOffset.UTC)
                    ),
                "https://uri.etsi.org/ngsi-ld/default-context/testedAt" to listOf(
                    mapOf(
                        "@type" to "https://uri.etsi.org/ngsi-ld/Property",
                        NGSILD_PROPERTY_VALUE to mapOf(
                            "@type" to NGSILD_DATE_TIME_TYPE,
                            "@value" to Instant.parse("2015-10-18T11:20:30.000001Z").atZone(ZoneOffset.UTC)
                        ),
                        NGSILD_CREATED_AT_IRI to
                            mapOf(
                                "@type" to NGSILD_DATE_TIME_TYPE,
                                "@value" to Instant.parse("2015-10-18T11:20:30.000001Z").atZone(ZoneOffset.UTC)
                            ),
                        NGSILD_MODIFIED_AT_IRI to
                            mapOf(
                                "@type" to NGSILD_DATE_TIME_TYPE,
                                "@value" to Instant.parse("2015-10-18T12:20:30.000001Z").atZone(ZoneOffset.UTC)
                            )
                    )
                ),
                "@id" to beehiveId.toString(),
                "@type" to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?options=sysAttrs")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "createdAt":"2015-10-18T11:20:30.000001Z",
                    "testedAt":{
                        "type": "Property",
                        "value":{
                            "type": "DateTime",
                            "@value":"2015-10-18T11:20:30.000001Z"
                        },
                        "createdAt":"2015-10-18T11:20:30.000001Z",
                        "modifiedAt":"2015-10-18T12:20:30.000001Z"
                    },
                    "@context": "${applicationProperties.contexts.core}"
                } 
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly serialize properties of type Date`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/testedAt" to listOf(
                    mapOf(
                        "@type" to "https://uri.etsi.org/ngsi-ld/Property",
                        NGSILD_PROPERTY_VALUE to mapOf(
                            "@type" to NGSILD_DATE_TYPE,
                            "@value" to LocalDate.of(2015, 10, 18)
                        )
                    )
                ),
                "@id" to beehiveId.toString(),
                "@type" to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "testedAt":{
                        "type": "Property",
                        "value":{
                            "type": "Date",
                            "@value":"2015-10-18"
                        }
                    },
                    "@context": "${applicationProperties.contexts.core}"
                } 
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly serialize properties of type Time`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/testedAt" to listOf(
                    mapOf(
                        "@type" to "https://uri.etsi.org/ngsi-ld/Property",
                        NGSILD_PROPERTY_VALUE to mapOf(
                            "@type" to NGSILD_TIME_TYPE,
                            "@value" to LocalTime.of(11, 20, 30)
                        )
                    )
                ),
                "@id" to "urn:ngsi-ld:Beehive:4567",
                "@type" to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "testedAt":{
                        "type": "Property",
                        "value":{
                            "type": "Time",
                            "@value":"11:20:30"
                        }
                    },
                    "@context": "${applicationProperties.contexts.core}"
                } 
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly serialize multi-attribute property having one instance`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/name" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Property",
                        NGSILD_PROPERTY_VALUE to "ruche",
                        NGSILD_DATASET_ID_IRI to mapOf(
                            JSONLD_ID_KW to "urn:ngsi-ld:Property:french-name"
                        )
                    )
                ),
                JSONLD_ID_KW to "urn:ngsi-ld:Beehive:4567",
                JSONLD_TYPE_KW to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "id":"urn:ngsi-ld:Beehive:4567",
                    "type": "Beehive",
                    "name":{"type": "Property","datasetId":"urn:ngsi-ld:Property:french-name","value":"ruche"},
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly serialize multi-attribute property having more than one instance`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/name" to
                    listOf(
                        mapOf(
                            JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Property",
                            NGSILD_PROPERTY_VALUE to "beehive",
                            NGSILD_DATASET_ID_IRI to mapOf(
                                JSONLD_ID_KW to "urn:ngsi-ld:Property:english-name"
                            )
                        ),
                        mapOf(
                            JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Property",
                            NGSILD_PROPERTY_VALUE to "ruche",
                            NGSILD_DATASET_ID_IRI to mapOf(
                                JSONLD_ID_KW to "urn:ngsi-ld:Property:french-name"
                            )
                        )
                    ),
                JSONLD_ID_KW to "urn:ngsi-ld:Beehive:4567",
                JSONLD_TYPE_KW to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                 {
                    "id":"urn:ngsi-ld:Beehive:4567",
                    "type": "Beehive",
                    "name":[
                        {
                            "type": "Property","datasetId":"urn:ngsi-ld:Property:english-name","value":"beehive"
                        },
                        {
                            "type": "Property","datasetId":"urn:ngsi-ld:Property:french-name","value":"ruche"
                        }
                    ],
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly serialize multi-attribute relationship having one instance`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/managedBy" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Relationship",
                        NGSILD_RELATIONSHIP_OBJECT to mapOf(
                            JSONLD_ID_KW to "urn:ngsi-ld:Beekeeper:1230"
                        ),
                        NGSILD_DATASET_ID_IRI to mapOf(
                            JSONLD_ID_KW to "urn:ngsi-ld:Dataset:managedBy:0215"
                        )
                    )
                ),
                JSONLD_ID_KW to "urn:ngsi-ld:Beehive:4567",
                JSONLD_TYPE_KW to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "id":"urn:ngsi-ld:Beehive:4567",
                    "type": "Beehive",
                    "managedBy": {
                      "type": "Relationship",
                       "datasetId":"urn:ngsi-ld:Dataset:managedBy:0215",
                        "object":"urn:ngsi-ld:Beekeeper:1230"
                    },
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly serialize a multivalued relationship`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/managedBy" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Relationship",
                        NGSILD_RELATIONSHIP_OBJECT to listOf(
                            mapOf(JSONLD_ID_KW to "urn:ngsi-ld:Beekeeper:1229"),
                            mapOf(JSONLD_ID_KW to "urn:ngsi-ld:Beekeeper:1230")
                        )
                    )
                ),
                JSONLD_ID_KW to "urn:ngsi-ld:Beehive:4567",
                JSONLD_TYPE_KW to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "id":"urn:ngsi-ld:Beehive:4567",
                    "type": "Beehive",
                    "managedBy": {
                      "type": "Relationship",
                      "object": [
                        "urn:ngsi-ld:Beekeeper:1229",
                        "urn:ngsi-ld:Beekeeper:1230"
                      ]
                    },
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should correctly serialize list attributes`() = runTest {
        initializeRetrieveEntityMocks()
        val entity = """
            {
                "id": "$beehiveId",
                "type": "Beehive",
                "listProperty": {
                    "type": "ListProperty",
                    "valueList": [12, "ordered", true]
                },
                "listRelationship": {
                    "type": "ListRelationship",
                    "objectList": [
                        { "object": "urn:ngsi-ld:LinkedEntity:02" },
                        { "object": "urn:ngsi-ld:LinkedEntity:01" }
                    ]
                },
                "@context": "${applicationProperties.contexts.core}"
            }
        """.trimIndent()

        coEvery { entityQueryService.queryEntity(any()) } returns expandJsonLdEntity(entity).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(entity)
    }

    @Test
    fun `get entity by id should include createdAt & modifiedAt if query param sysAttrs is present`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/managedBy" to listOf(
                    mapOf(
                        JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Relationship",
                        NGSILD_RELATIONSHIP_OBJECT to mapOf(
                            JSONLD_ID_KW to "urn:ngsi-ld:Beekeeper:1230"
                        ),
                        NGSILD_DATASET_ID_IRI to mapOf(
                            JSONLD_ID_KW to "urn:ngsi-ld:Dataset:managedBy:0215"
                        ),
                        NGSILD_CREATED_AT_IRI to
                            mapOf(
                                "@type" to NGSILD_DATE_TIME_TYPE,
                                "@value" to Instant.parse("2015-10-18T11:20:30.000001Z").atZone(ZoneOffset.UTC)
                            ),
                        NGSILD_MODIFIED_AT_IRI to
                            mapOf(
                                "@type" to NGSILD_DATE_TIME_TYPE,
                                "@value" to Instant.parse("2015-10-18T12:20:30.000001Z").atZone(ZoneOffset.UTC)
                            )
                    )
                ),
                JSONLD_ID_KW to "urn:ngsi-ld:Beehive:4567",
                JSONLD_TYPE_KW to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?options=sysAttrs")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody()
            .jsonPath("$..createdAt").isEqualTo("2015-10-18T11:20:30.000001Z")
            .jsonPath("$..modifiedAt").isEqualTo("2015-10-18T12:20:30.000001Z")
    }

    @Test
    fun `get entity by id should correctly serialize multi-attribute relationship having more than one instance`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "https://uri.etsi.org/ngsi-ld/default-context/managedBy" to
                    listOf(
                        mapOf(
                            JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Relationship",
                            NGSILD_RELATIONSHIP_OBJECT to mapOf(
                                JSONLD_ID_KW to "urn:ngsi-ld:Beekeeper:1229"
                            )
                        ),
                        mapOf(
                            JSONLD_TYPE_KW to "https://uri.etsi.org/ngsi-ld/Relationship",
                            NGSILD_RELATIONSHIP_OBJECT to mapOf(
                                JSONLD_ID_KW to "urn:ngsi-ld:Beekeeper:1230"
                            ),
                            NGSILD_DATASET_ID_IRI to mapOf(
                                JSONLD_ID_KW to "urn:ngsi-ld:Dataset:managedBy:0215"
                            )
                        )
                    ),
                JSONLD_ID_KW to "urn:ngsi-ld:Beehive:4567",
                JSONLD_TYPE_KW to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                 {
                    "id":"urn:ngsi-ld:Beehive:4567",
                    "type": "Beehive",
                    "managedBy":[
                       {
                          "type": "Relationship",
                          "object":"urn:ngsi-ld:Beekeeper:1229"
                       },
                       {
                          "type": "Relationship",
                          "datasetId":"urn:ngsi-ld:Dataset:managedBy:0215",
                          "object":"urn:ngsi-ld:Beekeeper:1230"
                       }
                    ],
                    "@context": "${applicationProperties.contexts.core}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should return 404 when entity does not exist`() {
        initializeRetrieveEntityMocks()
        coEvery {
            entityQueryService.queryEntity(any())
        } returns ResourceNotFoundException(entityNotFoundMessage("urn:ngsi-ld:BeeHive:TEST")).left()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/urn:ngsi-ld:BeeHive:TEST")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                    {
                      "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                      "title": "${entityNotFoundMessage("urn:ngsi-ld:BeeHive:TEST")}"
                    }
                """
            )
    }

    @Test
    fun `get entity by id should return 403 if user is not authorized to read an entity`() {
        initializeRetrieveEntityMocks()
        coEvery {
            entityQueryService.queryEntity("urn:ngsi-ld:BeeHive:TEST".toUri())
        } returns AccessDeniedException("User forbidden read access to entity urn:ngsi-ld:BeeHive:TEST").left()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/urn:ngsi-ld:BeeHive:TEST")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                    "title": "User forbidden read access to entity urn:ngsi-ld:BeeHive:TEST"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entity by id should return the warnings sent by the CSRs`() {
        val csr = gimmeRawCSR()
        coEvery {
            entityQueryService.queryEntity("urn:ngsi-ld:BeeHive:TEST".toUri())
        } returns ResourceNotFoundException("no entity").left()

        coEvery {
            distributedEntityConsumptionService
                .distributeRetrieveEntityOperation(any(), any(), any(), any())
        } returns (
            listOf(
                MiscellaneousWarning("message with\nline\nbreaks", csr),
                MiscellaneousWarning("message", csr)
            ) to emptyList()
            )

        webClient.get()
            .uri("/ngsi-ld/v1/entities/urn:ngsi-ld:BeeHive:TEST")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .exchange()
            .expectStatus().isNotFound
            .expectHeader().valueEquals(
                NGSILDWarning.HEADER_NAME,
                "199 urn:ngsi-ld:ContextSourceRegistration:test \"message with line breaks\"",
                "199 urn:ngsi-ld:ContextSourceRegistration:test \"message\""
            )
    }

    @Test
    fun `get entity by id should return 404 if no entity member left after applying pick and omit`() {
        initializeRetrieveEntityMocks()
        coEvery { entityQueryService.queryEntity(any()) } returns ExpandedEntity(
            mapOf(
                "@id" to beehiveId.toString(),
                "@type" to listOf("Beehive")
            )
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId?pick=name")
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.NOT_FOUND)
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                    "title": "No entity member left after applying pick and omit"
                }
                """.trimIndent()
            )
    }

    fun initializeQueryEntitiesMocks() {
        val compactedEntities = slot<List<CompactedEntity>>()

        coEvery {
            linkedEntityService.processLinkedEntities(capture(compactedEntities), any(), any())
        } answers {
            (compactedEntities.captured to emptyList<NGSILDWarning>()).right()
        }
    }

    @Test
    fun `get entities by type should not include temporal properties if query param sysAttrs is not present`() {
        initializeQueryEntitiesMocks()
        coEvery { entityQueryService.queryEntities(any()) } returns Pair(
            listOf(
                ExpandedEntity(
                    mapOf(
                        "@id" to beehiveId.toString(),
                        "@type" to listOf("Beehive")
                    )
                )
            ),
            1
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities?type=Beehive")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                [
                    {
                        "id": "$beehiveId",
                        "type": "Beehive",
                        "@context": "${applicationProperties.contexts.core}"
                    }
                ]
                """.trimMargin()
            )
            .jsonPath("[0].createdAt").doesNotExist()
            .jsonPath("[0].modifiedAt").doesNotExist()
    }

    @Test
    fun `get entities by type should include temporal properties if optional query param sysAttrs is present`() {
        initializeQueryEntitiesMocks()
        coEvery {
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = "https://uri.etsi.org/ngsi-ld/default-context/Beehive",
                    paginationQuery = PaginationQuery(offset = 0, limit = 30),
                    contexts = listOf(applicationProperties.contexts.core)
                )
            )
        } returns Pair(
            listOf(
                ExpandedEntity(
                    mapOf(
                        NGSILD_CREATED_AT_IRI to
                            mapOf(
                                "@type" to NGSILD_DATE_TIME_TYPE,
                                "@value" to Instant.parse("2015-10-18T11:20:30.000001Z").atZone(ZoneOffset.UTC)
                            ),
                        "@id" to beehiveId.toString(),
                        "@type" to listOf("Beehive")
                    )
                )
            ),
            1
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities?type=Beehive&options=sysAttrs")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                [
                    {
                        "id": "$beehiveId",
                        "type": "Beehive",
                        "createdAt":"2015-10-18T11:20:30.000001Z",
                        "@context": "${applicationProperties.contexts.core}"
                    }
                ]
                """.trimMargin()
            )
    }

    @Test
    fun `get entities should return 200 with prev and next link header if exists`() {
        initializeQueryEntitiesMocks()
        coEvery { entityQueryService.queryEntities(any()) } returns Pair(
            listOf(
                ExpandedEntity(
                    mapOf("@id" to "urn:ngsi-ld:Beehive:TESTC", "@type" to listOf("Beehive"))
                )
            ),
            3
        ).right()

        webClient.get()
            .uri(
                "/ngsi-ld/v1/entities/?type=Beehive" +
                    "&id=urn:ngsi-ld:Beehive:TESTC,urn:ngsi-ld:Beehive:TESTB,urn:ngsi-ld:Beehive:TESTD&limit=1&offset=1"
            )
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals(
                "Link",
                """
                    </ngsi-ld/v1/entities?type=Beehive&id=urn:ngsi-ld:Beehive:TESTC,urn:ngsi-ld:Beehive:TESTB,urn:ngsi-ld:Beehive:TESTD&limit=1&offset=0>;rel="prev";type="application/ld+json"
                """.trimIndent(),
                """
                    </ngsi-ld/v1/entities?type=Beehive&id=urn:ngsi-ld:Beehive:TESTC,urn:ngsi-ld:Beehive:TESTB,urn:ngsi-ld:Beehive:TESTD&limit=1&offset=2>;rel="next";type="application/ld+json"
                """.trimIndent()
            )
            .expectBody().json(
                """
                [
                    {
                        "id": "urn:ngsi-ld:Beehive:TESTC",
                        "type": "Beehive",
                        "@context": "${applicationProperties.contexts.core}"
                    }
                ]
                """.trimMargin()
            )
    }

    @Test
    fun `get entities should return 200 and empty response if requested offset does not exists`() {
        initializeQueryEntitiesMocks()
        coEvery {
            entityQueryService.queryEntities(any())
        } returns Pair(emptyList<ExpandedEntity>(), 0).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/?type=Beehive&limit=1&offset=9")
            .exchange()
            .expectStatus().isOk
            .expectBody().json("[]")
    }

    @Test
    fun `get entities should return 400 if limit is equal or less than zero`() {
        webClient.get()
            .uri("/ngsi-ld/v1/entities/?type=Beehive&limit=-1&offset=1")
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "Offset must be greater than zero and limit must be strictly greater than zero"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entities should return 403 if limit is greater than the maximum authorized limit`() {
        webClient.get()
            .uri("/ngsi-ld/v1/entities/?type=Beehive&limit=200&offset=1")
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/TooManyResults",
                    "title": "You asked for 200 results, but the supported maximum limit is 100"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entities with id and type should return 200`() {
        initializeQueryEntitiesMocks()
        coEvery {
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    ids = setOf(beehiveId),
                    typeSelection = BEEHIVE_IRI,
                    paginationQuery = PaginationQuery(offset = 0, limit = 30),
                    contexts = APIC_COMPOUND_CONTEXTS
                )
            )
        } returns Pair(
            listOf(
                ExpandedEntity(
                    mapOf(
                        "@id" to beehiveId.toString(),
                        "@type" to listOf("Beehive")
                    )
                )
            ),
            1
        ).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities?id=$beehiveId&type=$BEEHIVE_TERM")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isOk
            .expectBody().json(
                """
                [
                    {
                        "id": "$beehiveId",
                        "type": "Beehive",
                        "@context": "$APIC_COMPOUND_CONTEXT"
                    }
                ]
                """.trimMargin()
            )
    }

    @Test
    fun `get entities should return 200 and the number of results`() {
        initializeQueryEntitiesMocks()
        coEvery {
            entityQueryService.queryEntities(any())
        } returns Pair(emptyList<ExpandedEntity>(), 3).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/?type=Beehive&limit=0&offset=1&count=true")
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals(RESULTS_COUNT_HEADER, "3")
            .expectBody().json("[]")
    }

    @Test
    fun `get entities should return 400 if the number of results is requested with a limit less than zero`() {
        webClient.get()
            .uri("/ngsi-ld/v1/entities/?type=Beehive&limit=-1&offset=1&count=true")
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "Offset and limit must be greater than zero"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entities should allow a query not including a type request parameter`() {
        initializeQueryEntitiesMocks()
        coEvery {
            entityQueryService.queryEntities(any())
        } returns Pair(emptyList<ExpandedEntity>(), 0).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/?attrs=myProp")
            .exchange()
            .expectStatus().isOk
            .expectBody().json("[]")
    }

    @Test
    fun `get entities should query local entities without type restriction when type is wildcard`() {
        initializeQueryEntitiesMocks()
        coEvery {
            entityQueryService.queryEntities(
                match<EntitiesQueryFromGet> {
                    it.typeSelection == null && it.local
                }
            )
        } returns Pair(emptyList<ExpandedEntity>(), 0).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities?type=*")
            .exchange()
            .expectStatus().isOk
            .expectBody().json("[]")

        coVerify(exactly = 0) {
            distributedEntityConsumptionService.distributeQueryEntitiesOperation(any(), any(), any())
        }
    }

    @Test
    fun `get entities should return 400 if orderBy is used without local=true and some CSRs match the query`() {
        coEvery { distributedEntityConsumptionService.hasMatchingCSRsForQuery(any()) } returns true

        webClient.get()
            .uri("/ngsi-ld/v1/entities?type=BeeHive&orderBy=id")
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().jsonPath("$.type").isEqualTo(ErrorType.BAD_REQUEST_DATA.type.toString())
            .jsonPath("$.title").isEqualTo(ORDER_BY_WITH_MATCHING_CSR_MESSAGE)

        coVerify(exactly = 0) { entityQueryService.queryEntities(any()) }
    }

    @Test
    fun `get entities should accept orderBy without local=true if no CSR matches the query`() {
        initializeQueryEntitiesMocks()
        coEvery { distributedEntityConsumptionService.hasMatchingCSRsForQuery(any()) } returns false
        coEvery {
            entityQueryService.queryEntities(any())
        } returns Pair(emptyList<ExpandedEntity>(), 0).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities?type=BeeHive&orderBy=id")
            .exchange()
            .expectStatus().isOk
            .expectBody().json("[]")
    }

    @Test
    fun `get entities should accept orderBy with local=true without looking for matching CSRs`() {
        initializeQueryEntitiesMocks()
        coEvery {
            entityQueryService.queryEntities(any())
        } returns Pair(emptyList<ExpandedEntity>(), 0).right()

        webClient.get()
            .uri("/ngsi-ld/v1/entities?type=BeeHive&orderBy=id&local=true")
            .exchange()
            .expectStatus().isOk
            .expectBody().json("[]")

        coVerify(exactly = 0) { distributedEntityConsumptionService.hasMatchingCSRsForQuery(any()) }
    }

    @Test
    fun `get entities should return 400 if required parameters are missing`() {
        webClient.get()
            .uri("/ngsi-ld/v1/entities")
            .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "One of 'type', 'attrs', 'q', 'geoQ' must be provided in the query unless local is true"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entities should return 400 if q parameter is syntactically invalid`() {
        webClient.get()
            .uri("/ngsi-ld/v1/entities?q=temperature%3D%3D")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "Q query is invalid: Empty value after operator"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `get entities should return the warnings sent by the CSRs`() {
        val csr = gimmeRawCSR()
        initializeQueryEntitiesMocks()

        coEvery {
            entityQueryService.queryEntities(any())
        } returns (emptyList<ExpandedEntity>() to 0).right()

        coEvery {
            distributedEntityConsumptionService
                .distributeQueryEntitiesOperation(any(), any(), any())
        } returns Triple(
            listOf(
                MiscellaneousWarning("message with\nline\nbreaks", csr),
                MiscellaneousWarning("message", csr)
            ),
            emptyList(), emptyList()
        )

        webClient.get()
            .uri("/ngsi-ld/v1/entities?type=$BEEHIVE_TERM&count=true")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals(
                NGSILDWarning.HEADER_NAME,
                "199 urn:ngsi-ld:ContextSourceRegistration:test \"message with line breaks\"",
                "199 urn:ngsi-ld:ContextSourceRegistration:test \"message\""
            ).expectHeader().valueEquals(RESULTS_COUNT_HEADER, "0")
    }

    @Test
    fun `replace entity should return a 201 if JSON-LD payload is correct`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val breedingServiceId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.replaceEntity(any(), any<NgsiLdEntity>(), any())
        } returns EMPTY_UPDATE_RESULT.right()

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$breedingServiceId")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.replaceEntity(
                eq(breedingServiceId),
                match<NgsiLdEntity> {
                    it.id == breedingServiceId
                },
                any()
            )
        }
    }

    @Test
    fun `replace entity should return a 403 if user is not allowed to update the entity`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val breedingServiceId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.replaceEntity(breedingServiceId, any(), any())
        } returns AccessDeniedException("User forbidden to modify entity").left()

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$breedingServiceId")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                    "title": "User forbidden to modify entity"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `replace entity should return a 404 if entity does not exist`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val breedingServiceId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.replaceEntity(breedingServiceId, any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(breedingServiceId.toString())).left()

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$breedingServiceId")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNotFound
    }

    @Test
    fun `replace entity should return a 400 if id contained in payload is different from the one in URL`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val breedingServiceId = "urn:ngsi-ld:BreedingService:0215".toUri()

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$breedingServiceId")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "The id contained in the body is not the same as the one provided in the URL"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `replace entity should return a 405 if entity id is not present in the path`() {
        webClient.put()
            .uri("/ngsi-ld/v1/entities/")
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.METHOD_NOT_ALLOWED)
            .expectHeader().value(HttpHeaders.ALLOW) { assertAllowedMethods(it, "GET", "HEAD", "POST", "DELETE") }
    }

    @Test
    fun `replace entity should return the result from the BatchApiResponse`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val breedingServiceId = "urn:ngsi-ld:BreedingService:0214".toUri()
        val capturedExpandedEntity = slot<ExpandedEntity>()
        val result = mockkClass(BatchOperationResult::class, relaxed = true)
        val response = "test response"

        coEvery {
            distributedEntityProvisionService
                .distributeReplaceEntity(capture(capturedExpandedEntity), any(), any())
        } answers { result to capturedExpandedEntity.captured }

        coEvery {
            entityService.replaceEntity(breedingServiceId, any(), any())
        } returns EMPTY_UPDATE_RESULT.right()

        every { result.addEither(any(), any(), any()) } returns Unit

        every {
            result.toNonBatchEndpointResponse(any(), any())
        } returns ResponseEntity.status(HttpStatus.MULTI_STATUS).body(response)

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$breedingServiceId")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(207)
            .expectBody().equals(response)

        coVerify { result.addEither(any(), any()) }
        coVerify { result.toNonBatchEndpointResponse(any(), any()) }
    }

    @Test
    fun `replace entity should not try to call the context sources if local is true`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/breedingService.jsonld")
        val breedingServiceId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.replaceEntity(breedingServiceId, any(), any())
        } returns EMPTY_UPDATE_RESULT.right()

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$breedingServiceId?local=true")
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNoContent

        coVerify(exactly = 0) { distributedEntityProvisionService.distributeReplaceEntity(any(), any(), any()) }
    }

    @Test
    fun `append entity attribute should return a 204 if all attributes were appended`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/BreedingService_newProperty.json")
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()
        val appendResult = UpdateResult(
            listOf(fishNumberAttribute),
            emptyList()
        )

        coEvery {
            entityService.appendAttributes(any(), any(), any())
        } returns appendResult.right()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.appendAttributes(
                eq(entityId),
                any(),
                eq(false)
            )
        }
    }

    @Test
    fun `append entity attribute should return a 404 and not append if the entity does not have the requested type`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/BreedingService_newProperty.json")
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()
        coEvery {
            entityQueryService.checkEntityTypes(any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(entityId.toString())).left()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs?type=$APIARY_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNotFound

        coVerify { entityQueryService.checkEntityTypes(entityId, APIARY_IRI) }
        coVerify(exactly = 0) { entityService.appendAttributes(any(), any(), any()) }
    }

    @Test
    fun `append entity attribute should return a 207 if some attributes could not be appended`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/BreedingService_twoNewProperties.json")
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()
        val appendResult = UpdateResult(
            listOf(fishNumberAttribute),
            listOf(NotUpdatedDetails(fishSizeAttribute, "overwrite disallowed"))
        )

        coEvery {
            entityService.appendAttributes(any(), any(), any())
        } returns appendResult.right()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.MULTI_STATUS)
            .expectBody().json(
                """
                {
                    "updated":["$fishNumberAttribute"],
                    "notUpdated":[{"attributeName":"$fishSizeAttribute","reason":"overwrite disallowed"}]
                } 
                """.trimIndent()
            )

        coVerify {
            entityService.appendAttributes(
                eq(entityId),
                any(),
                eq(false)
            )
        }
    }

    @Test
    fun `append entity attribute should return a 204 when adding a new type to an entity`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/BreedingService_newType.json")
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()
        val appendTypeResult = UpdateResult(
            listOf(JSONLD_TYPE_KW),
            emptyList()
        )

        coEvery {
            entityService.appendAttributes(any(), any(), any())
        } returns appendTypeResult.right()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.NO_CONTENT)

        coVerify {
            entityService.appendAttributes(
                eq(entityId),
                any(),
                eq(false)
            )
        }
    }

    @Test
    fun `append entity attributes should accept a concise body`() {
        val entityId = "urn:ngsi-ld:Beehive:concise01".toUri()
        val appendResult = UpdateResult(
            updated = listOf("https://uri.etsi.org/ngsi-ld/default-context/isParkedIn"),
            notUpdated = emptyList()
        )

        coEvery {
            entityService.appendAttributes(any(), any(), any())
        } returns appendResult.right()

        val conciseAttrsBody = """
            {
                "isParkedIn": {
                    "object": "urn:ngsi-ld:Parking:01"
                }
            }
        """.trimIndent()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .contentType(MediaType.APPLICATION_JSON)
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .bodyValue(conciseAttrsBody)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.appendAttributes(eq(entityId), any(), eq(false))
        }
    }

    @Test
    fun `append entity attribute should return a 207 if types or attributes could not be appended`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/BreedingService_newInvalidTypeAndAttribute.json")
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.appendAttributes(any(), any(), any())
        } returns UpdateResult(
            updated = listOf(fishNumberAttribute),
            notUpdated = listOf(
                NotUpdatedDetails(JSONLD_TYPE_KW, "Append operation has unexpectedly failed"),
                NotUpdatedDetails(fishSizeAttribute, "overwrite disallowed")
            )
        ).right()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.MULTI_STATUS)
            .expectBody().json(
                """
                {
                    "updated":["$fishNumberAttribute"],
                    "notUpdated":[
                      {"attributeName":"$fishSizeAttribute","reason":"overwrite disallowed"},
                      {"attributeName":"$JSONLD_TYPE_KW","reason":"Append operation has unexpectedly failed"}
                    ]
                } 
                """.trimIndent()
            )
    }

    @Test
    fun `append entity attribute should return a 404 if entity does not exist`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/BreedingService_newProperty.json")
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.appendAttributes(eq(entityId), any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(entityId.toString())).left()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                    {
                      "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                      "title": "Entity urn:ngsi-ld:BreedingService:0214 does not exist"
                    }
                """.trimIndent()
            )
    }

    @Test
    @SuppressWarnings("MaxLineLength")
    fun `append entity attribute should return a 400 if the attribute is not NGSI-LD valid`() {
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()
        val invalidPayload =
            """
            {
                "connectsTo":{
                    "type": "Relationship"
                }
            }
            """.trimIndent()

        coEvery {
            entityService.appendAttributes(any(), any(), any())
        } returns BadRequestDataException(
            "Relationship https://ontology.eglobalmark.com/egm#connectsTo does not have an object field"
        ).left()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(invalidPayload)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "Relationship https://ontology.eglobalmark.com/egm#connectsTo does not have an object field"
                } 
                """.trimIndent()
            )
    }

    @Test
    fun `append entity attribute should return a 403 if user is not allowed to update entity`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/BreedingService_newProperty.json")
        val entityId = "urn:ngsi-ld:BreedingService:0214".toUri()

        coEvery {
            entityService.appendAttributes(entityId, any(), any())
        } returns AccessDeniedException("User forbidden write access to entity urn:ngsi-ld:BreedingService:0214").left()

        webClient.post()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                { 
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied", 
                    "title": "User forbidden write access to entity urn:ngsi-ld:BreedingService:0214", 
                } 
                """.trimIndent()
            )
    }

    @Test
    fun `partial attribute update should return a 204 if JSON-LD payload is correct`() {
        val jsonLdFile = loadSampleData("aquac/fragments/DeadFishes_partialAttributeUpdate.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val attrId = "fishNumber"
        val updateResult = UpdateResult(
            updated = listOf(fishNumberAttribute),
            notUpdated = emptyList()
        )

        coEvery {
            entityService.partialUpdateAttribute(any(), any())
        } returns updateResult.right()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs/$attrId")
            .header("Link", AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.partialUpdateAttribute(eq(entityId), any())
        }
    }

    @Test
    fun `partial attribute update should accept a concise fragment`() {
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val attrId = "fishNumber"
        val updateResult = UpdateResult(
            updated = listOf(fishNumberAttribute),
            notUpdated = emptyList()
        )

        coEvery {
            entityService.partialUpdateAttribute(any(), any())
        } returns updateResult.right()

        val conciseFragment = """
            {
                "value": 42.0,
                "subAttribute": "subAttributeValue"
            }
        """.trimIndent()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs/$attrId")
            .contentType(MediaType.APPLICATION_JSON)
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .bodyValue(conciseFragment)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.partialUpdateAttribute(eq(entityId), any())
        }
    }

    @Test
    fun `partial attribute update should return a 404 if entity does not exist`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_partialAttributeUpdate.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val attrId = "fishNumber"

        coEvery {
            entityService.partialUpdateAttribute(any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(entityId.toString())).left()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs/$attrId")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNotFound
    }

    @Test
    fun `partial attribute update should return a 404 if attribute does not exist`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_partialAttributeUpdate.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val attrId = "fishNumber"

        coEvery {
            entityService.partialUpdateAttribute(any(), any())
        } returns UpdateResult(
            updated = arrayListOf(),
            notUpdated = arrayListOf(
                NotUpdatedDetails(
                    fishNumberAttribute,
                    "Unknown attribute $fishNumberAttribute with datasetId urn:ngsi-ld:Dataset:1 in entity $entityId"
                )
            )
        ).right()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs/$attrId")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNotFound

        coVerify {
            entityService.partialUpdateAttribute(eq(entityId), any())
        }
    }

    @Test
    fun `partial attribute update should not authorize user without write rights on entity to update attribute`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_partialAttributeUpdate.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val attrId = "fishNumber"

        coEvery {
            entityService.partialUpdateAttribute(any(), any())
        } returns AccessDeniedException("User forbidden write access to entity urn:ngsi-ld:DeadFishes:019BN").left()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs/$attrId")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                { 
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied", 
                    "title": "User forbidden write access to entity urn:ngsi-ld:DeadFishes:019BN", 
                } 
                """.trimIndent()
            )
    }

    @Test
    fun `merge entity should return a 204 if JSON-LD payload is correct`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_mergeEntity.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val updateResult = UpdateResult(
            updated = listOf(fishNumberAttribute, fishSizeAttribute),
            notUpdated = emptyList()
        )

        coEvery {
            entityService.mergeEntity(any(), any(), any())
        } returns updateResult.right()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.mergeEntity(eq(entityId), any(), any())
        }
    }

    @Test
    fun `merge entity should return a 204 if JSON-LD payload is correct and use observedAt parameter`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_mergeEntity.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val updateResult = UpdateResult(
            updated = listOf(fishNumberAttribute, fishSizeAttribute),
            notUpdated = emptyList()
        )

        coEvery {
            entityService.mergeEntity(any(), any(), any())
        } returns updateResult.right()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId?observedAt=2019-12-04T12:00:00.00Z")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.mergeEntity(
                eq(entityId),
                any(),
                eq(ZonedDateTime.parse("2019-12-04T12:00:00.00Z"))
            )
        }
    }

    @Test
    fun `merge entity should return a 400 if optional parameter observedAt is not a datetime`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_mergeEntity.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId?observedAt=notDateTime")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "'observedAt' parameter is not a valid date"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `merge entity should return a 404 if entity does not exist`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_mergeEntity.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()

        coEvery {
            entityService.mergeEntity(any(), any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(entityId.toString())).left()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                {
                  "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                  "title": "${entityNotFoundMessage(entityId.toString())}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `merge entity should return a 403 if user is not allowed to update it`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_mergeEntity.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()

        coEvery {
            entityService.mergeEntity(any(), any(), any())
        } returns AccessDeniedException("User forbidden write access to entity urn:ngsi-ld:DeadFishes:019BN").left()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                    "title": "User forbidden write access to entity urn:ngsi-ld:DeadFishes:019BN"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `merge entity should return a 405 if entityId is missing`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_mergeEntity.json")

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.METHOD_NOT_ALLOWED)
            .expectHeader().value(HttpHeaders.ALLOW) { assertAllowedMethods(it, "GET", "HEAD", "POST", "DELETE") }
    }

    @Test
    fun `entity attributes update should return a 204 if JSON-LD payload is correct`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_updateEntityAttribute.json")
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val updateResult = UpdateResult(
            updated = listOf(fishNumberAttribute),
            notUpdated = emptyList()
        )

        coEvery {
            entityService.updateAttributes(any(), any())
        } returns updateResult.right()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.updateAttributes(eq(entityId), any())
        }
    }

    @Test
    fun `entity attributes update should return a 207 if some relationships objects are not found`() {
        val jsonLdFile = ClassPathResource(
            "/ngsild/aquac/fragments/DeadFishes_updateEntityAttributes_invalidAttribute.json"
        )
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()
        val notUpdatedAttribute = NotUpdatedDetails("removedFrom", "Property is not valid")

        coEvery {
            entityService.updateAttributes(any(), any())
        } returns UpdateResult(
            updated = listOf(fishNumberAttribute),
            notUpdated = listOf(notUpdatedAttribute)
        ).right()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.MULTI_STATUS)
    }

    @Test
    fun `entity attributes update should return a 207 if types could not be updated`() {
        val jsonLdFile = ClassPathResource(
            "/ngsild/aquac/fragments/DeadFishes_updateEntityAttributes_invalidType.json"
        )
        val entityId = "urn:ngsi-ld:DeadFishes:019BN".toUri()

        coEvery {
            entityService.updateAttributes(any(), any())
        } returns UpdateResult(
            updated = emptyList(),
            notUpdated = listOf(NotUpdatedDetails("type", "A type cannot be removed"))
        ).right()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.MULTI_STATUS)

        coVerify {
            entityService.updateAttributes(eq(entityId), any())
        }
    }

    @Test
    @SuppressWarnings("MaxLineLength")
    fun `entity attributes update should return a 504 if JSON-LD context is not correct`() {
        val payload =
            """
            {
                "name" : "My precious sensor Updated",
                "trigger" : "on"
            }
            """.trimIndent()
        val entityId = "urn:ngsi-ld:Sensor:0022CCC".toUri()
        val wrongContext = buildContextLinkHeader("https://easyglobalmarket.com/contexts/diat.jsonld")

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header("Link", wrongContext)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(payload)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.GATEWAY_TIMEOUT)
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/LdContextNotAvailable",
                    "title": "Remote context could not be loaded",
                    "detail": "Caused by: JsonLdError[code=There was a problem encountered loading a remote context [code=LOADING_REMOTE_CONTEXT_FAILED]., message=There was a problem encountered loading a remote context [https://easyglobalmarket.com/contexts/diat.jsonld]]"
                }
                """.trimIndent()
            )

        verify { entityService wasNot called }
    }

    @Test
    fun `entity attributes update should return a 404 if entity does not exist`() {
        val payload =
            """
            {
                "temperature": { "type": "Property", "value" : 17.0 },
                "@context": ["$APIC_COMPOUND_CONTEXT"]
            }
            """.trimIndent()

        coEvery {
            entityService.updateAttributes(any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(beehiveId.toString())).left()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs")
            .bodyValue(payload)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                    {
                      "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                      "title": "Entity urn:ngsi-ld:BeeHive:TESTC does not exist"
                    }
                """.trimIndent()
            )
    }

    @Test
    fun `entity attributes update should return a 403 if user is not allowed to update it`() {
        val jsonLdFile = ClassPathResource("/ngsild/aquac/fragments/DeadFishes_updateEntityAttribute.json")
        val entityId = "urn:ngsi-ld:Sensor:0022CCC".toUri()

        coEvery {
            entityService.updateAttributes(any(), any())
        } returns AccessDeniedException("User forbidden write access to entity urn:ngsi-ld:Sensor:0022CCC").left()

        webClient.patch()
            .uri("/ngsi-ld/v1/entities/$entityId/attrs")
            .header(HttpHeaders.LINK, AQUAC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(jsonLdFile)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                    "title": "User forbidden write access to entity urn:ngsi-ld:Sensor:0022CCC"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `delete entity should return a 204 if an entity has been successfully deleted`() {
        coEvery { entityService.deleteEntity(any()) } returns Unit.right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .exchange()
            .expectStatus().isNoContent
            .expectBody().isEmpty

        coVerify {
            entityService.deleteEntity(eq(beehiveId))
        }
    }

    @Test
    fun `delete entity should return a 404 and not delete the entity if it does not have the requested type`() {
        coEvery {
            entityQueryService.checkEntityTypes(any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(beehiveId.toString())).left()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities/$beehiveId?type=$APIARY_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNotFound

        coVerify { entityQueryService.checkEntityTypes(beehiveId, APIARY_IRI) }
        coVerify(exactly = 0) { entityService.deleteEntity(any()) }
    }

    @Test
    fun `delete entity should delete the entity if it has the requested type`() {
        coEvery { entityQueryService.checkEntityTypes(any(), any()) } returns Unit.right()
        coEvery { entityService.deleteEntity(any()) } returns Unit.right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities/$beehiveId?type=$BEEHIVE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNoContent

        coVerify { entityQueryService.checkEntityTypes(beehiveId, BEEHIVE_IRI) }
        coVerify { entityService.deleteEntity(beehiveId) }
    }

    @Test
    fun `delete entity should return a 404 if entity to be deleted has not been found`() {
        coEvery {
            entityService.deleteEntity(beehiveId)
        } returns ResourceNotFoundException(entityNotFoundMessage(beehiveId.toString())).left()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                {
                  "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                  "title": "${entityNotFoundMessage(beehiveId.toString())}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `delete entity should return a 500 if entity could not be deleted`() {
        coEvery {
            entityService.deleteEntity(any())
        } throws RuntimeException("Unexpected server error")

        webClient.delete()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR)
            .expectBody().json(
                """
                    {
                      "type": "https://uri.etsi.org/ngsi-ld/errors/InternalError",
                      "title": "java.lang.RuntimeException: Unexpected server error"
                    }
                    """
            )
    }

    @Test
    fun `delete entity should return a 403 is user is not authorized to delete an entity`() {
        coEvery {
            entityService.deleteEntity(beehiveId)
        } returns AccessDeniedException("User forbidden admin access to entity $beehiveId").left()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities/$beehiveId")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                    "title": "User forbidden admin access to entity $beehiveId"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `delete entity attribute should return a 204 if the attribute has been successfully deleted`() {
        coEvery {
            entityService.deleteAttribute(any(), any(), any(), any())
        } returns Unit.right()

        webClient.method(HttpMethod.DELETE)
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$TEMPERATURE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isNoContent
            .expectBody().isEmpty

        coVerify {
            entityService.deleteAttribute(
                eq(beehiveId),
                eq(TEMPERATURE_IRI),
                null,
                eq(false)
            )
        }
    }

    @Test
    fun `delete entity attribute should delete all instances if deleteAll flag is true`() {
        coEvery {
            entityService.deleteAttribute(any(), any(), any(), any())
        } returns Unit.right()

        webClient.method(HttpMethod.DELETE)
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$TEMPERATURE_TERM?deleteAll=true")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isNoContent
            .expectBody().isEmpty

        coVerify {
            entityService.deleteAttribute(
                eq(beehiveId),
                eq(TEMPERATURE_IRI),
                null,
                eq(true)
            )
        }
    }

    @Test
    fun `delete entity attribute should delete instance with the provided datasetId`() {
        val datasetId = "urn:ngsi-ld:Dataset:temperature:1"
        coEvery {
            entityService.deleteAttribute(any(), any(), any(), any())
        } returns Unit.right()

        webClient.method(HttpMethod.DELETE)
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$TEMPERATURE_TERM?datasetId=$datasetId")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isNoContent
            .expectBody().isEmpty

        coVerify {
            entityService.deleteAttribute(
                eq(beehiveId),
                eq(TEMPERATURE_IRI),
                eq(datasetId.toUri()),
                eq(false)
            )
        }
    }

    @Test
    fun `delete entity attribute should return a 404 if the entity is not found`() {
        coEvery {
            entityService.deleteAttribute(any(), any(), any(), any())
        } returns ResourceNotFoundException(entityNotFoundMessage(beehiveId.toString())).left()

        webClient.method(HttpMethod.DELETE)
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$TEMPERATURE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                      {
                        "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                        "title": "Entity urn:ngsi-ld:BeeHive:TESTC does not exist"
                      }
                """.trimIndent()
            )
    }

    @Test
    fun `delete entity attribute should return a 404 if the attribute is not found`() {
        coEvery {
            entityService.deleteAttribute(any(), any(), any(), any())
        } throws ResourceNotFoundException("Attribute Not Found")

        webClient.method(HttpMethod.DELETE)
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$TEMPERATURE_TERM?deleteAll=true")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                      {
                        "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                        "title": "Attribute Not Found"
                      }
                """.trimIndent()
            )
    }

    @Test
    fun `delete entity attribute should return a 400 if the request is not correct`() {
        coEvery {
            entityService.deleteAttribute(any(), any(), any(), any())
        } returns BadRequestDataException("Something is wrong with the request").left()

        webClient.method(HttpMethod.DELETE)
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$TEMPERATURE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.BAD_REQUEST)
            .expectBody().json(
                """
                {
                  "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                  "title": "Something is wrong with the request"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `delete entity attribute should return a 403 if user is not allowed to update entity`() {
        coEvery {
            entityService.deleteAttribute(any(), any(), any(), any())
        } returns AccessDeniedException("User forbidden write access to entity $beehiveId").left()

        webClient.method(HttpMethod.DELETE)
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$TEMPERATURE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isForbidden
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                    "title": "User forbidden write access to entity urn:ngsi-ld:BeeHive:TESTC"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `delete entity should return a 207 if some contextSources failed`() {
        val error = BatchEntityError(
            entityId = "urn:ngsi-ld:BreedingService:0214".toUri(),
            error = ConflictException("error").toProblemDetail(),
            registrationId = "id:2".toUri()
        )
        val firstResult = BatchOperationResult(
            mutableListOf("id:1".toUri()),
            mutableListOf(error)
        )
        coEvery {
            distributedEntityProvisionService.distributeDeleteEntity(any(), any())
        } returns firstResult

        coEvery {
            entityService.deleteEntity(any())
        } returns AccessDeniedException("User forbidden to delete entities").left()

        val expectedJson = """
                {
                    "success": ["id:1"],
                    "errors":[
                        {
                            "entityId":"urn:ngsi-ld:BreedingService:0214",
                            "error":{
                                "type": "https://uri.etsi.org/ngsi-ld/errors/Conflict",
                                "title": "error"
                            },
                            "registrationId": "id:2"
                        },
                        {
                            "entityId":"urn:ngsi-ld:BreedingService:0214",
                            "error":{
                                "type": "https://uri.etsi.org/ngsi-ld/errors/AccessDenied",
                                "title": "User forbidden to delete entities"
                            },
                            "registrationId":null
                        }
                    ]
                }
        """.trimIndent()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities/urn:ngsi-ld:BreedingService:0214")
            .exchange()
            .expectStatus().isEqualTo(207)
            .expectBody().json(expectedJson)
    }

    @Test
    fun `replace attribute should return a 204 if attribute has been successfully replaced`() {
        val attributeFragment = ClassPathResource("/ngsild/fragments/beehive_new_incoming_property.json")
        coEvery {
            entityService.replaceAttribute(any(), any())
        } returns UpdateResult(
            updated = listOf(INCOMING_IRI),
            notUpdated = emptyList()
        ).right()

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$INCOMING_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(attributeFragment)
            .exchange()
            .expectStatus().isNoContent

        coVerify {
            entityService.replaceAttribute(
                beehiveId,
                match {
                    it.first == INCOMING_IRI
                }
            )
        }
    }

    @Test
    fun `replace attribute should return a 404 if the attribute does not exist`() {
        val attributeFragment = ClassPathResource("/ngsild/fragments/beehive_new_incoming_property.json")
        coEvery {
            entityService.replaceAttribute(any(), any())
        } returns UpdateResult(
            updated = emptyList(),
            notUpdated = arrayListOf(
                NotUpdatedDetails(
                    INCOMING_IRI,
                    "Unknown attribute $INCOMING_IRI in entity $beehiveId"
                )
            )
        ).right()

        webClient.put()
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$INCOMING_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(attributeFragment)
            .exchange()
            .expectStatus().isNotFound
            .expectBody().json(
                """
                    {
                      "type": "https://uri.etsi.org/ngsi-ld/errors/ResourceNotFound",
                      "title": "Unknown attribute $INCOMING_IRI in entity $beehiveId"
                    }
                    """
            )
    }

    @Test
    fun `purge entities should return 204 when entities are successfully purged`() {
        coEvery {
            entityService.purgeEntities(any(), any(), any())
        } returns BatchOperationResult().right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities?type=$BEEHIVE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNoContent
            .expectBody().isEmpty

        coVerify { entityService.purgeEntities(any(), emptySet(), emptySet()) }
    }

    @Test
    fun `purge entities should return 400 when no filter parameter is provided`() {
        webClient.delete()
            .uri("/ngsi-ld/v1/entities")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "One of 'type', 'drop', 'keep', 'q', 'geoQ' must be provided in the query unless local is true"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `purge entities should return 400 when both keep and drop parameters are provided`() {
        webClient.delete()
            .uri("/ngsi-ld/v1/entities?type=$BEEHIVE_TERM&keep=$INCOMING_TERM&drop=$TEMPERATURE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().json(
                """
                {
                    "type": "https://uri.etsi.org/ngsi-ld/errors/BadRequestData",
                    "title": "Parameters 'keep' and 'drop' are mutually exclusive and cannot be used together"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `purge entities with keep parameter should call purgeEntities with expanded keep parameter`() {
        coEvery {
            entityService.purgeEntities(any(), any(), any())
        } returns BatchOperationResult().right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities?type=$BEEHIVE_TERM&keep=$INCOMING_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNoContent

        coVerify { entityService.purgeEntities(any(), setOf(INCOMING_IRI), emptySet()) }
    }

    @Test
    fun `purge entities with drop parameter should call purgeEntities with expanded drop parameter`() {
        coEvery {
            entityService.purgeEntities(any(), any(), any())
        } returns BatchOperationResult().right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities?type=$BEEHIVE_TERM&drop=$TEMPERATURE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNoContent

        coVerify { entityService.purgeEntities(any(), emptySet(), setOf(TEMPERATURE_IRI)) }
    }

    @Test
    fun `purge entities with local=true should skip CSR distribution`() {
        coEvery {
            entityService.purgeEntities(any(), any(), any())
        } returns BatchOperationResult().right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities?type=$BEEHIVE_TERM&local=true")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNoContent

        coVerify(exactly = 0) { distributedEntityProvisionService.distributePurgeEntities(any(), any(), any()) }
        coVerify { entityService.purgeEntities(any(), emptySet(), emptySet()) }
    }

    @Test
    fun `purge entities should skip CSR distribution and have no type restriction when type is wildcard`() {
        coEvery {
            entityService.purgeEntities(any(), any(), any())
        } returns BatchOperationResult().right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities?type=*")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isNoContent

        coVerify(exactly = 0) { distributedEntityProvisionService.distributePurgeEntities(any(), any(), any()) }
        coVerify {
            entityService.purgeEntities(
                match {
                    it.typeSelection == null && it.local
                },
                emptySet(),
                emptySet()
            )
        }
    }

    @Test
    fun `purge entities should return 207 when some entities could not be purged`() {
        val partialResult = BatchOperationResult(
            success = mutableListOf(beehiveId),
            errors = mutableListOf(
                BatchEntityError(
                    "urn:ngsi-ld:BeeHive:OTHER".toUri(),
                    ProblemDetail.forStatus(HttpStatus.BAD_REQUEST)
                )
            )
        )
        coEvery {
            entityService.purgeEntities(any(), any(), any())
        } returns partialResult.right()

        webClient.delete()
            .uri("/ngsi-ld/v1/entities?type=$BEEHIVE_TERM")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isEqualTo(HttpStatus.MULTI_STATUS)
    }

    private suspend fun mockEntityWithAttributes() {
        initializeRetrieveEntityMocks()
        val entity = """
            {
                "id": "$beehiveId",
                "type": "$BEEHIVE_TERM",
                "name": { "type": "Property", "value": "Eiffel Tower" },
                "temperature": [
                    {
                        "type": "Property",
                        "value": 22,
                        "unitCode": "CEL",
                        "observedAt": "2020-09-09T16:40:00.000Z"
                    },
                    { "type": "Property", "value": 23, "datasetId": "urn:ngsi-ld:Dataset:sensor" }
                ],
                "speed": { "type": "Property", "value": 55, "datasetId": "urn:ngsi-ld:Dataset:speedometer" },
                "street": {
                    "type": "LanguageProperty",
                    "languageMap": { "fr": "Grand Place", "nl": "Grote Markt" }
                },
                "address": { "type": "Property", "value": { "streetAddress": "Champ de Mars" } },
                "category": { "type": "Property", "value": ["monument", "tourism"] },
                "managedBy": { "type": "Relationship", "object": "urn:ngsi-ld:Beekeeper:01" },
                "@context": ["$APIC_COMPOUND_CONTEXT"]
            }
        """.trimIndent()
        coEvery { entityQueryService.queryEntity(beehiveId) } returns expandJsonLdEntity(entity).right()
    }

    private fun retrieveAttribute(path: String, accept: MediaType = MediaType.APPLICATION_JSON) =
        webClient.get()
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$path")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .accept(accept)
            .exchange()

    @Test
    fun `retrieve attribute should return the default instance with its sub-attributes`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("temperature")
            .expectStatus().isOk
            .expectHeader().contentType(MediaType.APPLICATION_JSON)
            .expectHeader().valueEquals(HttpHeaders.LINK, APIC_HEADER_LINK)
            .expectBody().json(
                """
                {
                    "type": "Property",
                    "value": 22,
                    "unitCode": "CEL",
                    "observedAt": "2020-09-09T16:40:00.000Z"
                }
                """.trimIndent(),
                JsonCompareMode.STRICT
            )
    }

    @Test
    fun `retrieve attribute should accept an expanded and URL-encoded attribute name`() = runTest {
        mockEntityWithAttributes()

        webClient.get()
            .uri("/ngsi-ld/v1/entities/{entityId}/attrs/{attrId}", beehiveId, TEMPERATURE_IRI)
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .exchange()
            .expectStatus().isOk
            .expectBody().jsonPath("$.value").isEqualTo(22)
    }

    @Test
    fun `retrieve attribute should include the context when JSON-LD is asked`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("name", JSON_LD_MEDIA_TYPE)
            .expectStatus().isOk
            .expectHeader().contentType(JSON_LD_MEDIA_TYPE)
            .expectBody().json(
                """
                {
                    "type": "Property",
                    "value": "Eiffel Tower",
                    "@context": "$APIC_COMPOUND_CONTEXT"
                }
                """.trimIndent(),
                JsonCompareMode.STRICT
            )
    }

    @Test
    fun `retrieve attribute should return the instance matching the datasetId`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("speed?datasetId=urn:ngsi-ld:Dataset:speedometer")
            .expectStatus().isOk
            .expectBody().json(
                """
                { "type": "Property", "value": 55, "datasetId": "urn:ngsi-ld:Dataset:speedometer" }
                """.trimIndent(),
                JsonCompareMode.STRICT
            )
    }

    @Test
    fun `retrieve attribute should return the default instance when datasetId is @none`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("temperature?datasetId=@none")
            .expectStatus().isOk
            .expectBody().jsonPath("$.value").isEqualTo(22)
    }

    @Test
    fun `retrieve attribute should return 404 when there is no default instance and no datasetId`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("speed")
            .expectStatus().isNotFound
            .expectBody().jsonPath("$.type").isEqualTo(ErrorType.RESOURCE_NOT_FOUND.type.toString())
    }

    @Test
    fun `retrieve attribute should return 404 when no instance matches the datasetId`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("temperature?datasetId=urn:ngsi-ld:Dataset:unknown")
            .expectStatus().isNotFound
            .expectBody().jsonPath("$.type").isEqualTo(ErrorType.RESOURCE_NOT_FOUND.type.toString())
    }

    @Test
    fun `retrieve attribute should return 404 when the attribute does not exist`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("unknown")
            .expectStatus().isNotFound
            .expectBody().json(
                """
                {
                    "type": "${ErrorType.RESOURCE_NOT_FOUND.type}",
                    "title": "${attributeNotFoundMessage("unknown", beehiveId)}"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `retrieve attribute should return 404 when the entity does not exist`() {
        coEvery {
            entityQueryService.queryEntity(any())
        } returns ResourceNotFoundException(entityNotFoundMessage(beehiveId)).left()

        retrieveAttribute("name")
            .expectStatus().isNotFound
            .expectBody().jsonPath("$.title").isEqualTo(entityNotFoundMessage(beehiveId))
    }

    @Test
    fun `retrieve attribute should return 400 when the entity id is not a valid URI`() {
        webClient.get()
            .uri("/ngsi-ld/v1/entities/invalidUri/attrs/name")
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().jsonPath("$.type").isEqualTo(ErrorType.BAD_REQUEST_DATA.type.toString())
    }

    @Test
    fun `retrieve attribute should return the attribute when the entity has the asked type`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("name?type=$BEEHIVE_TERM")
            .expectStatus().isOk
            .expectBody().jsonPath("$.value").isEqualTo("Eiffel Tower")
    }

    @Test
    fun `retrieve attribute should return 404 when the entity does not have the asked type`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("name?type=Vehicle")
            .expectStatus().isNotFound
            .expectBody().jsonPath("$.title").isEqualTo(entityNotFoundMessage(beehiveId))
    }

    @Test
    fun `retrieve attribute should return a LanguageProperty in the language asked`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("street?lang=fr")
            .expectStatus().isOk
            .expectBody().json(
                """
                { "type": "Property", "value": "Grand Place", "lang": "fr" }
                """.trimIndent(),
                JsonCompareMode.STRICT
            )
    }

    @Test
    fun `retrieve attribute should inline the linked entity when join is inline`() = runTest {
        mockEntityWithAttributes()
        val compactedEntity = slot<CompactedEntity>()
        coEvery {
            linkedEntityService.processLinkedEntities(capture(compactedEntity), any(), any())
        } answers {
            val managedBy = compactedEntity.captured["managedBy"] as Map<*, *>
            val inlined = managedBy + ("entity" to mapOf("id" to "urn:ngsi-ld:Beekeeper:01", "type" to "Beekeeper"))
            (listOf(compactedEntity.captured + ("managedBy" to inlined)) to emptyList<NGSILDWarning>()).right()
        }

        retrieveAttribute("managedBy?join=inline&joinLevel=2")
            .expectStatus().isOk
            .expectBody().json(
                """
                {
                    "type": "Relationship",
                    "object": "urn:ngsi-ld:Beekeeper:01",
                    "entity": { "id": "urn:ngsi-ld:Beekeeper:01", "type": "Beekeeper" }
                }
                """.trimIndent(),
                JsonCompareMode.STRICT
            )

        coVerify {
            linkedEntityService.processLinkedEntities(
                any<CompactedEntity>(),
                match { it.linkedEntityQuery?.join == JoinType.INLINE && it.linkedEntityQuery?.joinLevel == 2u },
                any()
            )
        }
    }

    @Test
    fun `retrieve attribute should return 400 when join is flat`() {
        retrieveAttribute("managedBy?join=flat")
            .expectStatus().isBadRequest
            .expectBody().jsonPath("$.title").isEqualTo(FLAT_JOIN_NOT_ALLOWED_ON_ATTRIBUTE_MESSAGE)
    }

    @Test
    fun `retrieve attribute should return 501 when entityMap is asked`() {
        retrieveAttribute("name?entityMap=true")
            .expectStatus().isEqualTo(HttpStatus.NOT_IMPLEMENTED)
    }

    @Test
    fun `retrieve attribute value should return the value of each kind of attribute`() = runTest {
        mockEntityWithAttributes()

        listOf(
            "name/value" to "\"Eiffel Tower\"",
            "temperature/value" to "22",
            "address/value" to """{ "streetAddress": "Champ de Mars" }""",
            "category/value" to """["monument", "tourism"]""",
            "street/value" to """{ "fr": "Grand Place", "nl": "Grote Markt" }""",
            "street/value?lang=nl" to "\"Grote Markt\"",
            "managedBy/value" to "\"urn:ngsi-ld:Beekeeper:01\""
        ).forEach { (path, expectedValue) ->
            retrieveAttribute(path)
                .expectStatus().isOk
                .expectBody().json(expectedValue, JsonCompareMode.STRICT)
        }
    }

    @Test
    fun `retrieve attribute value should answer application json even when JSON-LD is asked`() = runTest {
        mockEntityWithAttributes()

        retrieveAttribute("address/value", JSON_LD_MEDIA_TYPE)
            .expectStatus().isOk
            .expectHeader().contentType(MediaType.APPLICATION_JSON)
            .expectHeader().valueEquals(HttpHeaders.LINK, APIC_HEADER_LINK)
            .expectBody().json("""{ "streetAddress": "Champ de Mars" }""", JsonCompareMode.STRICT)
    }

    @Test
    fun `retrieve attribute value should return 404 when there is no default instance and no datasetId`() =
        runTest {
            mockEntityWithAttributes()

            retrieveAttribute("speed/value")
                .expectStatus().isNotFound
        }

    @Test
    fun `retrieve attribute value should return 400 when join is asked`() {
        retrieveAttribute("managedBy/value?join=inline")
            .expectStatus().isBadRequest
    }

    @Test
    fun `get on an unmapped path should return a 404 ResourceNotFound`() {
        retrieveAttribute("name/unknown")
            .expectStatus().isNotFound
            .expectBody().json(
                """
                {
                    "type": "${ErrorType.RESOURCE_NOT_FOUND.type}",
                    "title": "$UNKNOWN_PATH_MESSAGE"
                }
                """.trimIndent()
            )
    }

    @Test
    fun `set attribute value should return a 204 and pass the parsed value and parameters to the service`() {
        coEvery {
            entityService.setAttributeValue(any(), any(), any(), any(), any(), any(), any())
        } returns Unit.right()

        setAttributeValue(
            "datasetId=urn:ngsi-ld:Dataset:01&observedAt=2025-06-01T12:00:00Z&type=BeeHive",
            """{ "min": 1, "max": 2 }"""
        ).expectStatus().isNoContent

        coVerify {
            entityService.setAttributeValue(
                beehiveId,
                INCOMING_TERM,
                mapOf("min" to 1, "max" to 2),
                APIC_COMPOUND_CONTEXTS,
                "urn:ngsi-ld:Dataset:01".toUri(),
                ZonedDateTime.parse("2025-06-01T12:00:00Z"),
                BEEHIVE_IRI
            )
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["\"a string\"", "12.5", "true", "[1, 2]", "null"])
    fun `set attribute value should pass any JSON value to the service`(body: String) {
        coEvery {
            entityService.setAttributeValue(any(), any(), any(), any(), any(), any(), any())
        } returns Unit.right()

        setAttributeValue(body = body).expectStatus().isNoContent

        coVerify {
            entityService.setAttributeValue(
                beehiveId,
                INCOMING_TERM,
                mapper.readValue<Any?>(body),
                any(),
                any(),
                any(),
                any()
            )
        }
    }

    @Test
    fun `set attribute value should select the default instance when datasetId is @none`() {
        coEvery {
            entityService.setAttributeValue(any(), any(), any(), any(), any(), any(), any())
        } returns Unit.right()

        setAttributeValue("datasetId=@none").expectStatus().isNoContent

        coVerify {
            entityService.setAttributeValue(beehiveId, INCOMING_TERM, 12, any(), null, null, null)
        }
    }

    @Test
    fun `set attribute value should return a 400 InvalidRequest if the body is not valid JSON`() {
        setAttributeValue(body = """{"oops""")
            .expectStatus().isBadRequest
            .expectBody().jsonPath("$.type").isEqualTo(ErrorType.INVALID_REQUEST.type.toString())
    }

    @Test
    fun `set attribute value should return a 400 BadRequestData if the observedAt parameter is not a date`() {
        setAttributeValue("observedAt=yesterday")
            .expectStatus().isBadRequest
            .expectBody().jsonPath("$.type").isEqualTo(ErrorType.BAD_REQUEST_DATA.type.toString())
    }

    @Test
    fun `set attribute value should return a 400 BadRequestData if the attribute name is not valid`() {
        webClient.put()
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/in(valid/value")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue("12")
            .exchange()
            .expectStatus().isBadRequest
            .expectBody().jsonPath("$.type").isEqualTo(ErrorType.BAD_REQUEST_DATA.type.toString())
    }

    @Test
    fun `set attribute value should return a 501 if the local parameter is given`() {
        setAttributeValue("local=true").expectStatus().isEqualTo(HttpStatus.NOT_IMPLEMENTED)
    }

    @Test
    fun `set attribute value should return a 404 if the service does not find the attribute`() {
        coEvery {
            entityService.setAttributeValue(any(), any(), any(), any(), any(), any(), any())
        } returns ResourceNotFoundException("not found").left()

        setAttributeValue().expectStatus().isNotFound
    }

    private fun setAttributeValue(queryParams: String = "", body: String = "12") =
        webClient.put()
            .uri("/ngsi-ld/v1/entities/$beehiveId/attrs/$INCOMING_TERM/value?$queryParams")
            .header(HttpHeaders.LINK, APIC_HEADER_LINK)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(body)
            .exchange()

    private fun assertAllowedMethods(allowHeader: String, vararg expectedMethods: String) =
        assertEquals(expectedMethods.toSet(), allowHeader.split(",").map { it.trim() }.toSet())
}
