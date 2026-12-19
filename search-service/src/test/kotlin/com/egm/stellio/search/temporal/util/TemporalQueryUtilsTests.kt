package com.egm.stellio.search.temporal.util

import com.egm.stellio.search.common.model.Query
import com.egm.stellio.search.entity.model.EntitiesQueryFromPost
import com.egm.stellio.search.support.buildDefaultPagination
import com.egm.stellio.search.support.buildDefaultTestTemporalQuery
import com.egm.stellio.search.temporal.model.AttributeInstance
import com.egm.stellio.search.temporal.model.TemporalQuery
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.EntitySelector
import com.egm.stellio.shared.model.InvalidRequestException
import com.egm.stellio.shared.model.TooManyResultsException
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.ErrorMessages.Temporal.ORDER_BY_ONLY_ON_ID_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Temporal.tooHighTemporalLimitMessage
import com.egm.stellio.shared.util.INCOMING_IRI
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.OUTGOING_IRI
import com.egm.stellio.shared.util.shouldFail
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.shouldSucceedWith
import com.egm.stellio.shared.util.toUri
import io.mockk.every
import io.mockk.mockkClass
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertIterableEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertInstanceOf
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.test.context.ActiveProfiles
import org.springframework.util.LinkedMultiValueMap
import java.time.ZonedDateTime

@ActiveProfiles("test")
class TemporalQueryUtilsTests {

    @Test
    fun `composeTemporalEntitiesQueryFromGet should reject a query without type or attrs`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100

        composeTemporalEntitiesQueryFromGet(
            pagination,
            queryParams,
            APIC_COMPOUND_CONTEXTS,
            true
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "One of 'type', 'attrs', 'q', 'geoQ' must be provided in the query unless local is true",
                it.message
            )
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should reject a query with timerel but no time`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "before")

        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100

        composeTemporalEntitiesQueryFromGet(
            pagination,
            queryParams,
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals("'timerel' and 'time' must be used in conjunction", it.message)
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should reject a query without timerel and time`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("type", "Beehive")

        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100

        composeTemporalEntitiesQueryFromGet(
            pagination,
            queryParams,
            APIC_COMPOUND_CONTEXTS,
            true
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals("'timerel' and 'time' must be used in conjunction", it.message)
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should reject temporalValues with aggregatedValues`() = runTest {
        val queryParams = gimmeTemporalEntitiesQueryParams()
        queryParams.replace("options", listOf("aggregatedValues,temporalValues"))
        queryParams.add("aggrMethods", "sum")
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100

        composeTemporalEntitiesQueryFromGet(
            pagination,
            queryParams,
            APIC_COMPOUND_CONTEXTS,
            true
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(
                "Found different temporal representations in 'options' query parameter, only one can be provided",
                it.message
            )
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should reject an invalid format value`() = runTest {
        val queryParams = gimmeTemporalEntitiesQueryParams()
        queryParams.add("format", "invalid")
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100

        composeTemporalEntitiesQueryFromGet(
            pagination,
            queryParams,
            APIC_COMPOUND_CONTEXTS,
            true
        ).shouldFail {
            assertInstanceOf<InvalidRequestException>(it)
            assertEquals("Invalid value for temporal representation: 'invalid'", it.message)
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should reject an invalid options value`() = runTest {
        val queryParams = gimmeTemporalEntitiesQueryParams()
        queryParams.replace("options", listOf("invalidOptions"))
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100

        composeTemporalEntitiesQueryFromGet(
            pagination,
            queryParams,
            APIC_COMPOUND_CONTEXTS,
            true
        ).shouldFail {
            assertInstanceOf(InvalidRequestException::class.java, it)
            assertEquals("'invalidOptions' is not a valid value for the options query parameter", it.message)
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should parse a valid temporal query`() = runTest {
        val queryParams = gimmeTemporalEntitiesQueryParams()

        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100
        every { pagination.temporalLimitDefault } returns 100

        val temporalEntitiesQuery =
            composeTemporalEntitiesQueryFromGet(pagination, queryParams, APIC_COMPOUND_CONTEXTS)
                .shouldSucceedAndResult()

        assertEquals(
            setOf("urn:ngsi-ld:BeeHive:TESTC".toUri(), "urn:ngsi-ld:BeeHive:TESTB".toUri()),
            temporalEntitiesQuery.entitiesQuery.ids
        )
        assertEquals(
            "$BEEHIVE_IRI,$APIARY_IRI",
            temporalEntitiesQuery.entitiesQuery.typeSelection
        )
        assertEquals(setOf(INCOMING_IRI, OUTGOING_IRI), temporalEntitiesQuery.entitiesQuery.attrs)
        assertEquals(
            buildDefaultTestTemporalQuery(
                timerel = TemporalQuery.Timerel.BETWEEN,
                timeAt = ZonedDateTime.parse("2019-10-17T07:31:39Z"),
                endTimeAt = ZonedDateTime.parse("2019-10-18T07:31:39Z")
            ),
            temporalEntitiesQuery.temporalQuery
        )
        assertTrue(temporalEntitiesQuery.temporalRepresentation == TemporalRepresentation.TEMPORAL_VALUES)
        assertFalse(temporalEntitiesQuery.withAudit)
        assertEquals(10, temporalEntitiesQuery.entitiesQuery.paginationQuery.limit)
        assertEquals(2, temporalEntitiesQuery.entitiesQuery.paginationQuery.offset)
        assertEquals(true, temporalEntitiesQuery.entitiesQuery.paginationQuery.count)
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should parse query parameters with audit enabled`() = runTest {
        val queryParams = gimmeTemporalEntitiesQueryParams()
        queryParams["options"] = listOf("audit")

        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100
        every { pagination.temporalLimitDefault } returns 1000

        val temporalEntitiesQuery =
            composeTemporalEntitiesQueryFromGet(pagination, queryParams, APIC_COMPOUND_CONTEXTS)
                .shouldSucceedAndResult()

        assertTrue(temporalEntitiesQuery.withAudit)
    }

    private fun gimmeTemporalEntitiesQueryParams(): LinkedMultiValueMap<String, String> {
        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "between")
        queryParams.add("timeAt", "2019-10-17T07:31:39Z")
        queryParams.add("endTimeAt", "2019-10-18T07:31:39Z")
        queryParams.add("type", "BeeHive,Apiary")
        queryParams.add("attrs", "incoming,outgoing")
        queryParams.add("id", "urn:ngsi-ld:BeeHive:TESTC,urn:ngsi-ld:BeeHive:TESTB")
        queryParams.add("datasetId", "urn:ngsi-ld:Dataset:Test1,urn:ngsi-ld:Dataset:Test2")
        queryParams.add("options", "temporalValues")
        queryParams.add("limit", "10")
        queryParams.add("offset", "2")
        queryParams.add("count", "true")
        return queryParams
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should parse a query with one attrs parameter`() = runTest {
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100
        every { pagination.temporalLimitDefault } returns 1000

        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "after")
        queryParams.add("timeAt", "2019-10-17T07:31:39Z")
        queryParams.add("attrs", "outgoing")

        val temporalQuery =
            composeTemporalEntitiesQueryFromGet(pagination, queryParams, APIC_COMPOUND_CONTEXTS)
                .shouldSucceedAndResult()

        assertEquals(1, temporalQuery.entitiesQuery.attrs.size)
        assertTrue(temporalQuery.entitiesQuery.attrs.contains(OUTGOING_IRI))
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should parse a query with two attrs parameters`() = runTest {
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100
        every { pagination.temporalLimitDefault } returns 1000

        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "after")
        queryParams.add("timeAt", "2019-10-17T07:31:39Z")
        queryParams.add("attrs", "incoming,outgoing")

        val temporalQuery =
            composeTemporalEntitiesQueryFromGet(pagination, queryParams, APIC_COMPOUND_CONTEXTS)
                .shouldSucceedAndResult()

        assertEquals(2, temporalQuery.entitiesQuery.attrs.size)
        assertIterableEquals(setOf(INCOMING_IRI, OUTGOING_IRI), temporalQuery.entitiesQuery.attrs)
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should parse a query with no attrs parameter`() = runTest {
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100
        every { pagination.temporalLimitDefault } returns 1000

        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "after")
        queryParams.add("timeAt", "2019-10-17T07:31:39Z")

        val temporalQuery =
            composeTemporalEntitiesQueryFromGet(pagination, queryParams, APIC_COMPOUND_CONTEXTS)
                .shouldSucceedAndResult()
        assertTrue(temporalQuery.entitiesQuery.attrs.isEmpty())
    }

    @Test
    fun `buildTemporalQuery should parse lastN when it is a positive integer`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "after")
        queryParams.add("timeAt", "2019-10-17T07:31:39Z")
        queryParams.add("lastN", "2")

        val temporalQuery = buildTemporalQuery(
            queryParams,
            buildDefaultPagination(),
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldSucceedAndResult()

        assertEquals(2, temporalQuery.instanceLimit)
        assertEquals(2, temporalQuery.lastN)
    }

    @Test
    fun `buildTemporalQuery should reject invalid pagination values and conflicting directions`() {
        val invalidParams = listOf(
            mapOf("lastN" to "A"), mapOf("lastN" to "0"), mapOf("lastN" to "-2"),
            mapOf("firstN" to "A"), mapOf("firstN" to "0"), mapOf("firstN" to "-2"),
            mapOf("offsetN" to "A"), mapOf("offsetN" to "-1"),
            mapOf("firstN" to "2", "lastN" to "3")
        )
        invalidParams.forEach { params ->
            val queryParams = LinkedMultiValueMap<String, String>()
            params.forEach { (key, value) -> queryParams.add(key, value) }
            assertTrue(
                buildTemporalQuery(
                    queryParams,
                    buildDefaultPagination(),
                    false,
                    TemporalRepresentation.NORMALIZED
                ).isLeft(),
                params.toString()
            )
        }
    }

    @Test
    fun `buildTemporalQuery should parse firstN and offsetN`() {
        val params = LinkedMultiValueMap<String, String>()
        params.add("firstN", "20")
        params.add("offsetN", "4")
        val pagination = buildDefaultPagination()
        val query = buildTemporalQuery(
            params,
            pagination,
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldSucceedAndResult()
        assertEquals(20, query.instanceLimit)
        assertEquals(20, query.firstN)
        assertEquals(4, query.offsetN)
        assertNull(query.lastN)
    }

    @ParameterizedTest
    @CsvSource("none,0,5", "firstN,3,3", "lastN,3,3", "firstN,12,12", "lastN,12,12", "firstN,20,20", "lastN,20,20")
    fun `buildTemporalQuery should use the requested or default temporal page size`(
        parameter: String,
        requested: Int,
        expected: Int
    ) {
        val params = LinkedMultiValueMap<String, String>()
        if (parameter != "none") params.add(parameter, requested.toString())
        val query = buildTemporalQuery(
            params,
            buildDefaultPagination(temporalLimitDefault = 5, temporalLimitMax = 20),
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldSucceedAndResult()
        assertEquals(expected, query.instanceLimit)
    }

    @ParameterizedTest
    @CsvSource("firstN,21", "lastN,21", "firstN,2147483647", "lastN,2147483647")
    fun `buildTemporalQuery should reject page sizes above the maximum`(parameter: String, requested: Int) {
        buildTemporalQuery(
            LinkedMultiValueMap(mapOf(parameter to listOf(requested.toString()))),
            buildDefaultPagination(temporalLimitDefault = 5, temporalLimitMax = 20),
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldFail {
            assertInstanceOf(TooManyResultsException::class.java, it)
            assertEquals(tooHighTemporalLimitMessage(parameter, requested, 20), it.message)
        }
    }

    @ParameterizedTest
    @CsvSource("firstN,12,12", "lastN,12,12", "firstN,20,20", "lastN,20,20")
    fun `composeTemporalEntitiesQueryFromPost should accept page sizes up to the maximum`(
        parameter: String,
        requested: Int,
        expected: Int
    ) = runTest {
        val body = mapOf(
            "type" to "Query",
            "entities" to listOf(mapOf("type" to "BeeHive")),
            "temporalQ" to mapOf("timerel" to "after", "timeAt" to "2024-11-07T07:31:39Z", parameter to requested)
        )
        val query = composeTemporalEntitiesQueryFromPost(
            buildDefaultPagination(temporalLimitDefault = 5, temporalLimitMax = 20),
            Query(body).shouldSucceedAndResult(),
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedAndResult()
        assertEquals(expected, query.temporalQuery.instanceLimit)
    }

    @Test
    fun `buildTemporalQuery should treat time and timerel as optional`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()

        val temporalQuery = buildTemporalQuery(
            queryParams,
            buildDefaultPagination(),
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldSucceedAndResult()

        assertNull(temporalQuery.timeAt)
        assertNull(temporalQuery.timerel)
    }

    @Test
    fun `buildTemporalQuery should parse a query with a timeproperty parameter`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timeproperty", "createdAt")

        val temporalQuery = buildTemporalQuery(
            queryParams,
            buildDefaultPagination(),
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldSucceedAndResult()

        assertEquals(AttributeInstance.TemporalProperty.CREATED_AT, temporalQuery.timeproperty)
    }

    @Test
    fun `buildTemporalQuery should default timeproperty to observedAt when not provided`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()

        val temporalQuery = buildTemporalQuery(
            queryParams,
            buildDefaultPagination(),
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldSucceedAndResult()

        assertEquals(AttributeInstance.TemporalProperty.OBSERVED_AT, temporalQuery.timeproperty)
    }

    @Test
    fun `buildTemporalQuery should raise an error when timeproperty is unknown`() = runTest {
        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timeproperty", "unknown")

        buildTemporalQuery(
            queryParams,
            buildDefaultPagination(),
            false,
            TemporalRepresentation.NORMALIZED
        ).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals("Invalid value for 'timeproperty': unknown", it.message)
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should parse a query with one datasetId parameter`() = runTest {
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100
        every { pagination.temporalLimitDefault } returns 1000

        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "after")
        queryParams.add("timeAt", "2024-11-07T07:31:39Z")
        queryParams.add("datasetId", "urn:ngsi-ld:Dataset:Test1")

        val temporalQuery =
            composeTemporalEntitiesQueryFromGet(pagination, queryParams, APIC_COMPOUND_CONTEXTS)
                .shouldSucceedAndResult()
        assertEquals(1, temporalQuery.entitiesQuery.datasetId.size)
        assertEquals("urn:ngsi-ld:Dataset:Test1", temporalQuery.entitiesQuery.datasetId.first())
    }

    @Test
    fun `composeTemporalEntitiesQueryFromGet should parse a query with two datasetIds parameters`() = runTest {
        val pagination = mockkClass(ApplicationProperties.Pagination::class)
        every { pagination.limitDefault } returns 30
        every { pagination.limitMax } returns 100
        every { pagination.temporalLimitDefault } returns 1000

        val queryParams = LinkedMultiValueMap<String, String>()
        queryParams.add("timerel", "after")
        queryParams.add("timeAt", "2024-11-07T07:31:39Z")
        queryParams.add("datasetId", "urn:ngsi-ld:Dataset:Test1,urn:ngsi-ld:Dataset:Test2")

        val temporalQuery =
            composeTemporalEntitiesQueryFromGet(pagination, queryParams, APIC_COMPOUND_CONTEXTS)
                .shouldSucceedAndResult()
        assertEquals(2, temporalQuery.entitiesQuery.datasetId.size)
        assertIterableEquals(
            setOf("urn:ngsi-ld:Dataset:Test1", "urn:ngsi-ld:Dataset:Test2"),
            temporalQuery.entitiesQuery.datasetId
        )
    }

    @Test
    fun `composeTemporalEntitiesQueryFromPost should parse a Query datatype with a TemporalQuery`() = runTest {
        val query = """
            {
                "type": "Query",
                "entities": [{
                    "type": "BeeHive"
                }],
                "attrs": ["attr1"],
                "temporalQ": {
                    "timerel": "between",
                    "timeAt": "2024-11-07T07:31:39Z",
                    "endTimeAt": "2024-11-12T07:31:39Z",
                    "timeproperty": "modifiedAt"
                }
            }
        """.trimIndent()

        composeTemporalEntitiesQueryFromPost(
            buildDefaultPagination(30, 100),
            Query(query.deserializeAsMap()).shouldSucceedAndResult(),
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldSucceedWith {
            assertThat((it.entitiesQuery as EntitiesQueryFromPost).entitySelectors)
                .hasSize(1)
                .contains(EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI))
            assertThat(it.temporalQuery)
                .isEqualTo(
                    TemporalQuery(
                        timerel = TemporalQuery.Timerel.BETWEEN,
                        timeAt = ZonedDateTime.parse("2024-11-07T07:31:39Z"),
                        endTimeAt = ZonedDateTime.parse("2024-11-12T07:31:39Z"),
                        timeproperty = AttributeInstance.TemporalProperty.MODIFIED_AT,
                        instanceLimit = 100
                    )
                )
        }
    }

    @Test
    fun `composeTemporalEntitiesQueryFromPost should parse aggrMethods as a comma separated string or an array`() =
        runTest {
            listOf(listOf("sum", "avg"), "sum,avg").forEach { aggrMethods ->
                val query = mapOf(
                    "type" to "Query",
                    "entities" to listOf(mapOf("type" to "BeeHive")),
                    "temporalQ" to mapOf(
                        "timerel" to "after",
                        "timeAt" to "2024-11-07T07:31:39Z",
                        "aggrMethods" to aggrMethods
                    )
                )

                composeTemporalEntitiesQueryFromPost(
                    buildDefaultPagination(30, 100),
                    Query(query).shouldSucceedAndResult(),
                    LinkedMultiValueMap(mapOf("options" to listOf("aggregatedValues"))),
                    APIC_COMPOUND_CONTEXTS
                ).shouldSucceedWith {
                    assertEquals(
                        listOf(TemporalQuery.Aggregate.SUM, TemporalQuery.Aggregate.AVG),
                        it.temporalQuery.aggrMethods
                    )
                }
            }
        }

    @ParameterizedTest
    @ValueSource(strings = ["id", "id;asc", "id;desc"])
    fun `composeTemporalEntitiesQueryFromGet should accept an orderBy on id`(orderBy: String) = runTest {
        val queryParams = gimmeTemporalEntitiesQueryParams()
        queryParams.add("orderBy", orderBy)

        composeTemporalEntitiesQueryFromGet(buildDefaultPagination(30, 100), queryParams, APIC_COMPOUND_CONTEXTS, true)
            .shouldSucceedAndResult()
    }

    @ParameterizedTest
    @ValueSource(strings = ["name", "createdAt", "id,name", "name;desc", "id,id", "id;dist-asc"])
    fun `composeTemporalEntitiesQueryFromGet should reject an orderBy on another member than id`(orderBy: String) =
        runTest {
            val queryParams = gimmeTemporalEntitiesQueryParams()
            queryParams.add("orderBy", orderBy)

            composeTemporalEntitiesQueryFromGet(
                buildDefaultPagination(30, 100),
                queryParams,
                APIC_COMPOUND_CONTEXTS,
                true
            ).shouldFail {
                assertInstanceOf(BadRequestDataException::class.java, it)
                assertEquals(ORDER_BY_ONLY_ON_ID_MESSAGE, it.message)
            }
        }

    @Test
    fun `composeTemporalEntitiesQueryFromPost should reject an ordering on another member than id`() = runTest {
        val body = mapOf(
            "type" to "Query",
            "entities" to listOf(mapOf("type" to "BeeHive")),
            "temporalQ" to mapOf("timerel" to "after", "timeAt" to "2024-11-07T07:31:39Z"),
            "ordering" to mapOf("orderBy" to listOf("id", "name"))
        )

        composeTemporalEntitiesQueryFromPost(
            buildDefaultPagination(30, 100),
            Query(body).shouldSucceedAndResult(),
            LinkedMultiValueMap(),
            APIC_COMPOUND_CONTEXTS
        ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals(ORDER_BY_ONLY_ON_ID_MESSAGE, it.message)
        }
    }
}
