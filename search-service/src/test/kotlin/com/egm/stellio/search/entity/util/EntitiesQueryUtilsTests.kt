package com.egm.stellio.search.entity.util

import arrow.core.Either
import arrow.core.raise.either
import com.egm.stellio.search.common.model.OrderBy
import com.egm.stellio.search.common.model.Query
import com.egm.stellio.search.entity.model.EntitiesQueryFromPost
import com.egm.stellio.search.support.buildDefaultPagination
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.ENTITY_TYPE_WILDCARD
import com.egm.stellio.shared.model.EntitySelector
import com.egm.stellio.shared.model.NGSILD_DEFAULT_VOCAB
import com.egm.stellio.shared.model.NGSILD_LOCATION_IRI
import com.egm.stellio.shared.model.NGSILD_OBSERVATION_SPACE_IRI
import com.egm.stellio.shared.queryparameter.AttributePath
import com.egm.stellio.shared.queryparameter.ComparisonNode
import com.egm.stellio.shared.queryparameter.ComparisonOperator
import com.egm.stellio.shared.queryparameter.GeoQuery
import com.egm.stellio.shared.queryparameter.Georel
import com.egm.stellio.shared.queryparameter.LinkedEntityQuery.Companion.JoinType
import com.egm.stellio.shared.queryparameter.SingleValue
import com.egm.stellio.shared.queryparameter.ValueType
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.BEEKEEPER_IRI
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidLanguageTagInOrderByMessage
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidLanguageTagInQQueryMessage
import com.egm.stellio.shared.util.INCOMING_IRI
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.NGSILD_TEST_CORE_CONTEXTS
import com.egm.stellio.shared.util.OUTGOING_IRI
import com.egm.stellio.shared.util.shouldFail
import com.egm.stellio.shared.util.shouldFailWith
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.shouldSucceedWith
import com.egm.stellio.shared.util.toUri
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertInstanceOf
import org.springframework.test.context.ActiveProfiles
import org.springframework.util.LinkedMultiValueMap
import org.springframework.util.MultiValueMap
import java.net.URI

@ActiveProfiles("test")
class EntitiesQueryUtilsTests {

    @Test
    fun `composeEntitiesQueryFromGet should parse query parameters`() = runTest {
        val requestParams = gimmeEntitiesQueryParams()
        val entitiesQuery = composeEntitiesQueryFromGet(
            buildDefaultPagination(1, 20),
            requestParams,
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedAndResult()

        assertEquals("$BEEHIVE_IRI,$APIARY_IRI", entitiesQuery.typeSelection)
        assertEquals(setOf(INCOMING_IRI, OUTGOING_IRI), entitiesQuery.attrs)
        assertEquals(
            setOf("urn:ngsi-ld:BeeHive:TESTC".toUri(), "urn:ngsi-ld:BeeHive:TESTB".toUri()),
            entitiesQuery.ids
        )
        assertEquals(".*BeeHive.*", entitiesQuery.idPattern)
        assertEquals(
            ComparisonNode(
                "brandName",
                ComparisonOperator.NEQ,
                SingleValue("Mercedes", ValueType.STRING)
            ),
            entitiesQuery.q
        )
        assertEquals(setOf("urn:ngsi-ld:Dataset:Test1", "urn:ngsi-ld:Dataset:Test2"), entitiesQuery.datasetId)
        assertEquals(true, entitiesQuery.paginationQuery.count)
        assertEquals(1, entitiesQuery.paginationQuery.offset)
        assertEquals(10, entitiesQuery.paginationQuery.limit)
        assertEquals(
            setOf("urn:ngsi-ld:Beekeper:A".toUri(), "urn:ngsi-ld:Beekeeper:B".toUri()),
            entitiesQuery.linkedEntityQuery?.containedBy
        )
        assertEquals(JoinType.INLINE, entitiesQuery.linkedEntityQuery?.join)
        assertEquals(1, entitiesQuery.linkedEntityQuery?.joinLevel?.toInt())
    }

    @Test
    fun `composeEntitiesQueryFromGet should set default values in query parameters`() = runTest {
        val requestParams = LinkedMultiValueMap<String, String>()
        val entitiesQuery = composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            requestParams,
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldSucceedAndResult()

        assertEquals(null, entitiesQuery.typeSelection)
        assertEquals(emptySet<String>(), entitiesQuery.attrs)
        assertEquals(emptySet<URI>(), entitiesQuery.ids)
        assertEquals(null, entitiesQuery.idPattern)
        assertEquals(null, entitiesQuery.q)
        assertEquals(emptySet<String>(), entitiesQuery.datasetId)
        assertEquals(false, entitiesQuery.paginationQuery.count)
        assertEquals(0, entitiesQuery.paginationQuery.offset)
        assertEquals(30, entitiesQuery.paginationQuery.limit)
    }

    @Test
    fun `composeEntitiesQueryFromGet should make query local without type restriction when type is wildcard`() = runTest {
        val requestParams = LinkedMultiValueMap<String, String>().apply {
            add("type", "*")
        }
        val entitiesQuery = composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            requestParams,
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldSucceedAndResult()

        assertEquals(null, entitiesQuery.typeSelection)
        assertEquals(true, entitiesQuery.local)
    }

    @Test
    fun `composeEntitiesQueryFromGet should return a BadRequest error when type selection is invalid`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("type", "BeeHive|")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals("Invalid type selection: 'BeeHive|'", it.message)
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should return a BadRequest error when scopeQ is invalid`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("type", "BeeHive")
                add("scopeQ", "/a,,/b")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals("Scope query is invalid: /a,,/b", it.message)
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should return a BadRequest error when join is not recognized`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("join", "unknown")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals(
                "Invalid 'join' parameter: 'unknown', must be 'flat', 'inline', or '@none'",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should fail when joinLevel is not a positive integer`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("join", "flat")
                add("joinLevel", "-1")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals(
                "Invalid 'joinLevel' parameter: '-1', must be a positive integer",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should return a BadRequest error when joinLevel is set without join`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("joinLevel", "1")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "Parameter 'join' is required when 'joinLevel' or 'containedBy' are specified",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should fail when containedBy is set without join`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("containedBy", "urn:ngsi-ld:BeeHive:TESTA,urn:ngsi-ld:BeeHive:TESTC")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "Parameter 'join' is required when 'joinLevel' or 'containedBy' are specified",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should return a BadRequest error when a member is in pick and omit`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("pick", "attr1,attr2")
                add("omit", "attr2,attr3")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals(
                "Entity member cannot be present in both 'pick' and 'omit'",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should return a BadRequest error when attrs and pick are specified`() = runTest {
        composeEntitiesQueryFromGet(
            buildDefaultPagination(30, 100),
            LinkedMultiValueMap<String, String>().apply {
                add("pick", "attr1,attr2")
                add("attrs", "attr1,attr2")
            },
            NGSILD_TEST_CORE_CONTEXTS
        ).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals("Cannot use 'attrs' with 'pick' or 'omit'", it.message)
        }
    }

    private fun gimmeEntitiesQueryParams(): LinkedMultiValueMap<String, String> {
        val requestParams = LinkedMultiValueMap<String, String>()
        requestParams.add("type", "BeeHive,Apiary")
        requestParams.add("attrs", "incoming,outgoing")
        requestParams.add("id", "urn:ngsi-ld:BeeHive:TESTC,urn:ngsi-ld:BeeHive:TESTB")
        requestParams.add("idPattern", ".*BeeHive.*")
        requestParams.add("q", "brandName!=Mercedes")
        requestParams.add("datasetId", "urn:ngsi-ld:Dataset:Test1,urn:ngsi-ld:Dataset:Test2")
        requestParams.add("count", "true")
        requestParams.add("offset", "1")
        requestParams.add("limit", "10")
        requestParams.add("format", "keyValues")
        requestParams.add("containedBy", "urn:ngsi-ld:Beekeper:A,urn:ngsi-ld:Beekeeper:B")
        requestParams.add("join", "inline")
        requestParams.add("joinLevel", "1")
        return requestParams
    }

    @Test
    fun `composeEntitiesQueryFromPost should parse a valid complete Query datatype`() = runTest {
        val query = """
            {
                "type": "Query",
                "entities": [{
                    "id": "urn:ngsi-ld:BeeHive:TESTC",
                    "idPattern": "urn:ngsi-ld:BeeHive:*",
                    "type": "BeeHive"
                }],
                "attrs": ["attr1", "attr2"],
                "q": "temperature>32",
                "geoQ": {
                    "geometry": "Point",
                    "coordinates": [1.0, 1.0],
                    "georel": "equals",
                    "geoproperty": "observationSpace"
                },
                "temporalQ": {
                    "timerel": "between",
                    "timeAt": "2023-10-01T12:34:56Z",
                    "endTimeAt": "2023-10-02T12:34:56Z",
                    "lastN": 10,
                    "timeproperty": "observedAt"
                },
                "scopeQ": "/Nantes",
                "datasetId": ["urn:ngsi-ld:Dataset:Test1", "urn:ngsi-ld:Dataset:Test2"],
                "join": "flat",
                "joinLevel": "2",
                "containedBy": ["urn:ngsi-ld:BeeHive:TESTA", "urn:ngsi-ld:BeeHive:TESTB"],
                "ordering": {
                    "orderBy": "id"
                }
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            assertNotNull(it.entitySelectors)
            assertEquals(1, it.entitySelectors!!.size)
            val entitySelector = it.entitySelectors[0]
            assertEquals("urn:ngsi-ld:BeeHive:TESTC".toUri(), entitySelector.id)
            assertEquals("urn:ngsi-ld:BeeHive:*", entitySelector.idPattern)
            assertEquals(BEEHIVE_IRI, entitySelector.typeSelection)
            assertEquals(setOf("${NGSILD_DEFAULT_VOCAB}attr1", "${NGSILD_DEFAULT_VOCAB}attr2"), it.attrs)
            assertInstanceOf(ComparisonNode::class.java, it.q)
            assertEquals(GeoQuery.GeometryType.POINT, it.geoQuery?.geometry)
            assertEquals("[1.0, 1.0]", it.geoQuery?.coordinates)
            assertEquals(Georel.EQUALS.key, it.geoQuery?.georel)
            assertEquals(NGSILD_OBSERVATION_SPACE_IRI, it.geoQuery?.geoproperty)
            assertEquals("/Nantes", it.scopeQ)
            assertEquals(setOf("urn:ngsi-ld:Dataset:Test1", "urn:ngsi-ld:Dataset:Test2"), it.datasetId)
            assertEquals(JoinType.FLAT, it.linkedEntityQuery?.join)
            assertEquals(2, it.linkedEntityQuery?.joinLevel?.toInt())
            assertEquals(
                setOf("urn:ngsi-ld:BeeHive:TESTA".toUri(), "urn:ngsi-ld:BeeHive:TESTB".toUri()),
                it.linkedEntityQuery?.containedBy
            )
            assertEquals(it.ordering.orderBy.first().direction, OrderBy.Direction.ASC)
            assertEquals(it.ordering.orderBy.first().attributePath.term, "id")
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should parse a valid simple Query datatype`() = runTest {
        val query = """
            {
                "type": "Query",
                "entities": [{
                    "type": "BeeHive"
                }],
                "attrs": ["attr1"],
                "q": "temperature>32"
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            assertEquals(BEEHIVE_IRI, it.entitySelectors!![0].typeSelection)
            assertEquals(setOf("${NGSILD_DEFAULT_VOCAB}attr1"), it.attrs)
            assertInstanceOf(ComparisonNode::class.java, it.q)
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should not URL-decode the q member of a Query`() = runTest {
        val query = """
            {
                "type": "Query",
                "entities": [{
                    "type": "BeeHive"
                }],
                "q": "name==\"A+B%20C\""
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            val value = (it.q as ComparisonNode).value as SingleValue
            assertEquals("\"A+B%20C\"", value.raw)
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should parse jsonKeys and expandValues as comma separated strings or arrays`() =
        runTest {
            mapOf(
                "a,b" to setOf("a", "b"),
                " a , b," to setOf("a", "b"),
                "a" to setOf("a"),
                "" to emptySet(),
                listOf("a", "b") to setOf("a", "b")
            ).forEach { (input, expected) ->
                val query = serializeObject(
                    mapOf("type" to "Query", "q" to "temperature>32", "jsonKeys" to input, "expandValues" to input)
                )

                composeEntitiesQueryFromPostRequest(
                    buildDefaultPagination(30, 100),
                    query,
                    LinkedMultiValueMap(),
                    APIC_COMPOUND_CONTEXTS
                ).shouldSucceedWith {
                    assertEquals(expected, it.jsonKeys)
                    assertEquals(expected, it.expandValues)
                }
            }
        }

    @Test
    fun `composeEntitiesQueryFromPost should reject a non string jsonKeys`() = runTest {
        val query = """
            {
                "type": "Query",
                "q": "temperature>32",
                "jsonKeys": 12
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should default to location geoproperty if not provided`() = runTest {
        val query = """
            {
                "type": "Query",
                "geoQ": {
                    "geometry": "Point",
                    "coordinates": [1.0, 1.0],
                    "georel": "equals"
                }
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            assertEquals(NGSILD_LOCATION_IRI, it.geoQuery?.geoproperty)
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should parse a Query datatype with multiple entity selectors`() = runTest {
        val query = """
            {
                "type": "Query",
                "entities": [
                    {
                        "idPattern": "urn:ngsi-ld:BeeHive:*",
                        "type": "BeeHive"
                    },
                    {
                        "type": "Apiary"
                    },                    
                    {
                        "id": "urn:ngsi-ld:Beekeeper:Jules",
                        "type": "Beekeeper"
                    }
                ]
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            assertThat(it.entitySelectors)
                .hasSize(3)
                .containsAll(
                    listOf(
                        EntitySelector(id = null, idPattern = "urn:ngsi-ld:BeeHive:*", typeSelection = BEEHIVE_IRI),
                        EntitySelector(id = null, idPattern = null, typeSelection = APIARY_IRI),
                        EntitySelector(
                            id = "urn:ngsi-ld:Beekeeper:Jules".toUri(),
                            idPattern = null,
                            typeSelection = BEEKEEPER_IRI
                        )
                    )
                )
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should make query local without type restriction when entity selector type is wildcard`() =
        runTest {
            val query = """
                {
                    "type": "Query",
                    "entities": [
                        {
                            "type": "BeeHive"
                        },
                        {
                            "idPattern": "urn:ngsi-ld:Apiary:*",
                            "type": "*"
                        }
                    ]
                }
            """.trimIndent()

            composeEntitiesQueryFromPostRequest(
                buildDefaultPagination(30, 100),
                query,
                LinkedMultiValueMap(),
                APIC_COMPOUND_CONTEXTS
            ).shouldSucceedWith {
                assertEquals(true, it.local)
                assertThat(it.entitySelectors)
                    .hasSize(2)
                    .containsAll(
                        listOf(
                            EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI),
                            EntitySelector(
                                id = null,
                                idPattern = "urn:ngsi-ld:Apiary:*",
                                typeSelection = ENTITY_TYPE_WILDCARD
                            )
                        )
                    )
            }
        }

    @Test
    fun `composeEntitiesQueryFromPost should not validate a too wide Query`() {
        val query = """
            {
                "type": "Query"
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "One of 'entities', 'attrs', 'q', 'geoQ' must be provided in the query unless local is true",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should accept a Query without any filter if local is true`() {
        val query = """
            {
                "type": "Query"
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(mapOf("local" to listOf("true"))),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceed()
    }

    @Test
    fun `composeEntitiesQueryFromPost should not validate a Query if an entity id is not a URI`() {
        val query = """
            {
                "type": "Query",
                "entities": [{
                    "id": "notAUri",
                    "type": "BeeHive"
                }]
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals("Invalid URI: notAUri", it.message)
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should not validate a Query if an entity type is empty`() {
        val query = """
            {
                "type": "Query",
                "entities": [{
                    "type": ""
                }]
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals("Invalid type selection: ''", it.message)
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should not validate a Query if joinLevel is invalid`() {
        val query = """
            {
                "type": "Query",
                "joinLevel": -1
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "Invalid 'joinLevel' parameter: '-1', must be a positive integer",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should not validate a Query if join is invalid`() {
        val query = """
            {
                "type": "Query",
                "join": "unknown"
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "Invalid 'join' parameter: 'unknown', must be 'flat', 'inline', or '@none'",
                it.message
            )
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should not validate a Query if pick and omit are invalid`() {
        val query = """
            {
                "type": "Query",
                "pick": ["attr1", "attr2"],
                "omit": ["attr2", "attr3"]
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals("Entity member cannot be present in both 'pick' and 'omit'", it.message)
        }
    }

    @Test
    fun `composeEntitiesQueryFromPost should parse a Query with multiple orderBy`() {
        val query = """
            {
                "type": "Query",
                "entities": [{
                    "type": "BeeHive"
                }],
                "ordering": {
                    "orderBy": ["id", "name;desc", "name[surname]"]
                }
            }
        """.trimIndent()

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            query,
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            assertEquals(it.ordering.orderBy[0].attributePath, AttributePath("id", APIC_COMPOUND_CONTEXTS))
            assertEquals(it.ordering.orderBy[0].direction, OrderBy.Direction.ASC)
            assertEquals(it.ordering.orderBy[1].attributePath, AttributePath("name", APIC_COMPOUND_CONTEXTS))
            assertEquals(it.ordering.orderBy[1].direction, OrderBy.Direction.DESC)
            assertEquals(it.ordering.orderBy[2].attributePath, AttributePath("name[surname]", APIC_COMPOUND_CONTEXTS))
            assertEquals(it.ordering.orderBy[2].direction, OrderBy.Direction.ASC)
        }
    }

    private fun composeEntitiesQueryFromPostRequest(
        defaultPagination: ApplicationProperties.Pagination,
        requestBody: String,
        requestParams: MultiValueMap<String, String>,
        contexts: List<String>
    ): Either<APIException, EntitiesQueryFromPost> = either {
        val query = Query(requestBody.deserializeAsMap()).bind()
        composeEntitiesQueryFromPost(
            defaultPagination,
            query,
            requestParams,
            contexts
        ).bind()
    }

    @Test
    fun `composeEntitiesQueryFromGet should parse the langProperties parameter`() = runTest {
        val requestParams = LinkedMultiValueMap<String, String>()
        requestParams.add("q", "street[fr]==\"Grand Place\"")
        requestParams.add("langProperties", "street,name")

        composeEntitiesQueryFromGet(buildDefaultPagination(30, 100), requestParams, APIC_COMPOUND_CONTEXTS)
            .shouldSucceedWith { assertEquals(setOf("street", "name"), it.langProperties) }
    }

    @Test
    fun `composeEntitiesQueryFromGet should reject a trailing path that is not a language tag in langProperties`() =
        runTest {
            val requestParams = LinkedMultiValueMap<String, String>()
            requestParams.add("q", "street[city.name]==\"Berlin\"")
            requestParams.add("langProperties", "street")

            composeEntitiesQueryFromGet(buildDefaultPagination(30, 100), requestParams, APIC_COMPOUND_CONTEXTS)
                .shouldFailWith {
                    it is BadRequestDataException &&
                        it.message == invalidLanguageTagInQQueryMessage("street[city.name]")
                }
        }

    @Test
    fun `composeEntitiesQueryFromPost should parse langProperties and reject a trailing path that is not a language tag`() =
        runTest {
            val query = mapOf("type" to "Query", "q" to "street[fr]==\"Grand Place\"", "langProperties" to "street")
            composeEntitiesQueryFromPostRequest(
                buildDefaultPagination(30, 100),
                serializeObject(query),
                LinkedMultiValueMap(),
                APIC_COMPOUND_CONTEXTS
            ).shouldSucceedWith { assertEquals(setOf("street"), it.langProperties) }

            composeEntitiesQueryFromPostRequest(
                buildDefaultPagination(30, 100),
                serializeObject(query.plus("q" to "street[city]==\"Berlin\"")),
                LinkedMultiValueMap(),
                APIC_COMPOUND_CONTEXTS
            ).shouldFailWith { it is BadRequestDataException }
        }

    @Test
    fun `composeEntitiesQueryFromGet should apply jsonKeys and langProperties to orderBy`() = runTest {
        val requestParams = LinkedMultiValueMap<String, String>()
        requestParams.add("orderBy", "street[fr],address[city]")
        requestParams.add("jsonKeys", "address")
        requestParams.add("langProperties", "street")

        composeEntitiesQueryFromGet(buildDefaultPagination(30, 100), requestParams, APIC_COMPOUND_CONTEXTS)
            .shouldSucceedWith {
                val (street, address) = it.ordering.orderBy.map { orderBy -> orderBy.attributePath }
                assertEquals("fr", street.languageTag)
                assertEquals(listOf("city"), address.trailingPath)
            }
    }

    @Test
    fun `composeEntitiesQueryFromPost should apply jsonKeys and langProperties to orderBy`() = runTest {
        val query = mapOf(
            "type" to "Query",
            "attrs" to listOf("street"),
            "ordering" to mapOf("orderBy" to listOf("street[fr]", "address[city]")),
            "jsonKeys" to listOf("address"),
            "langProperties" to listOf("street")
        )

        composeEntitiesQueryFromPostRequest(
            buildDefaultPagination(30, 100),
            serializeObject(query),
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            val (street, address) = it.ordering.orderBy.map { orderBy -> orderBy.attributePath }
            assertEquals("fr", street.languageTag)
            assertEquals(listOf("city"), address.trailingPath)
        }
    }

    @Test
    fun `composeEntitiesQueryFromGet should reject an orderBy that is not a language tag in langProperties`() =
        runTest {
            val requestParams = LinkedMultiValueMap<String, String>()
            requestParams.add("orderBy", "street[city.name];desc")
            requestParams.add("langProperties", "street")

            composeEntitiesQueryFromGet(buildDefaultPagination(30, 100), requestParams, APIC_COMPOUND_CONTEXTS)
                .shouldFailWith {
                    it is BadRequestDataException &&
                        it.message == invalidLanguageTagInOrderByMessage("street[city.name]")
                }
        }
}
