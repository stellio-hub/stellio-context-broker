package com.egm.stellio.search.common

import com.egm.stellio.search.common.model.Query
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.NotImplementedException
import com.egm.stellio.shared.util.JsonUtils.deserializeAsMap
import com.egm.stellio.shared.util.NGSILD_TEST_CORE_CONTEXT
import com.egm.stellio.shared.util.shouldFail
import com.egm.stellio.shared.util.shouldSucceed
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertInstanceOf
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

class QueryTests {

    @Test
    fun `Query constructor should not validate a Query if the type is not correct`() {
        val query = """
            {
                "type": "NotAQuery",
                "attrs": ["attr1", "attr2"]
            }
        """.trimIndent()

        Query(query.deserializeAsMap()).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertEquals("Type must be 'Query'", it.message)
        }
    }

    @Test
    fun `Query constructor should not validate a Query with unexpected parameters`() {
        val query = """
            {
                "type": "Query",
                "property": "anUnexpectedProperty"
            }
        """.trimIndent()

        Query(query.deserializeAsMap()).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertThat(it.message).startsWith("Query could not be parsed:")
        }
    }

    @ParameterizedTest
    @CsvSource(
        delimiter = ';',
        value = ["csf;\"a==1\"", "createEntityMap;true", "entityMapLifetime;\"PT1H\""]
    )
    fun `Query constructor should return a NotImplemented error for a not implemented member`(
        member: String,
        value: String
    ) {
        val query = """
            {
                "type": "Query",
                "$member": $value
            }
        """.trimIndent()

        Query(query.deserializeAsMap()).shouldFail {
            assertInstanceOf<NotImplementedException>(it)
            assertEquals("Member '$member' is not yet implemented", it.message)
        }
    }

    @Test
    fun `Query constructor should not validate a Query if an entity selector has no type member`() {
        val query = """
            {
                "type": "Query",
                "entities": [
                    {
                        "idPattern": "urn:ngsi-ld:BeeHive:*"
                    }
                ]
            }
        """.trimIndent()

        Query(query.deserializeAsMap()).shouldFail {
            assertInstanceOf<BadRequestDataException>(it)
            assertThat(it.message).startsWith("Query could not be parsed:")
        }
    }

    @Test
    fun `Query constructor should ignore a context provided in the Query object`() {
        val query = """
            {
                "type": "Query",
                "entities": [
                    {
                        "type": "BeeHive"
                    }
                ],
                "@context": "$NGSILD_TEST_CORE_CONTEXT"
            }
        """.trimIndent()

        Query(query.deserializeAsMap()).shouldSucceed()
    }
}
