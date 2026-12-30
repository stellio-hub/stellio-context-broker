package com.egm.stellio.shared.util

import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.queryparameter.parseQQuery
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidLanguageTagInQQueryMessage
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.springframework.test.context.ActiveProfiles

@ActiveProfiles("test")
class QueryUtilsTests {

    @Test
    fun `toSqlArray should escape single quotes`() = runTest {
        assertEquals("ARRAY['placed''italie']", listOf("placed'italie").toSqlArray())
    }

    @Test
    fun `toSqlList should escape single quotes`() = runTest {
        assertEquals("('placed''italie')", listOf("placed'italie").toSqlList())
    }

    @Test
    fun `buildScopeQQuery should escape single quotes in an exact match scope`() = runTest {
        assertEquals(
            """
            exists (select * from unnest(scopes) as scope
            where scope = '/agri''food')
            """.trimIndent(),
            buildScopeQQuery("/agri'food")
        )
    }

    @Test
    fun `buildScopeQQuery should escape single quotes in a pattern-based scope`() = runTest {
        assertEquals(
            """
            exists (select * from unnest(scopes) as scope
            where scope similar to '/agri''food(/%)?')
            """.trimIndent(),
            buildScopeQQuery("/agri'food/#")
        )
    }

    @Test
    fun `buildScopeQQuery should translate + to a single level and escape _ in a pattern-based scope`() = runTest {
        assertEquals(
            """
            exists (select * from unnest(scopes) as scope
            where scope similar to '/a\_b/[^/]+(/%)?')
            """.trimIndent(),
            buildScopeQQuery("/a_b/+/#")
        )
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            "/Madrid", "/Madrid/Gardens/#", "/#", "/Madrid/+/ParqueNorte", "/public/+/#", "/Città_1/Zone2",
            "(/Madrid/Districts;/CompanyA)|/CompanyB", "(/Madrid/Districts;/CompanyA),/CompanyB/#", "(/a)",
            "/a,/b", "/a|/b", "a", "levelA/levelB", "levelA/+/#", "(a;/b)|c/#"
        ]
    )
    fun `validateScopeQ should accept a valid scope query`(scopeQ: String) {
        validateScopeQ(scopeQ).shouldSucceedWith { assertEquals(scopeQ, it) }
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            "/a,,/b", "(/a", "/a;", "/a)", "1a", "/1a", "a//b", "//a", "/a/", "/a/#/b", "/a#", "/a b", "/a'b",
            "((/a))", "", "/a;/b", "(/a/#)", "(/a;/b)/#", "/a|/#", "/#,/a"
        ]
    )
    fun `validateScopeQ should reject an invalid scope query`(scopeQ: String) {
        validateScopeQ(scopeQ).shouldFail {
            assertInstanceOf(BadRequestDataException::class.java, it)
            assertEquals("Scope query is invalid: $scopeQ", it.message)
        }
    }

    @Test
    fun `checkLanguageTags should accept the language tags of the attributes named in langProperties`() = runTest {
        val q = """street[fr]=="Grand Place";street[@none]=="Grote Markt"|street[*]~="Grand.*""""
        parseQQuery(q).shouldSucceedWith {
            it.checkLanguageTags(setOf("street"), APIC_COMPOUND_CONTEXTS).shouldSucceed()
        }
    }

    @Test
    fun `checkLanguageTags should accept any trailing path of an attribute not named in langProperties`() = runTest {
        parseQQuery("""address[city]=="Berlin";street[fr]=="Grand Place"""").shouldSucceedWith {
            it.checkLanguageTags(setOf("name"), APIC_COMPOUND_CONTEXTS).shouldSucceed()
        }
    }

    @Test
    fun `checkLanguageTags should reject a trailing path that is not a language tag for a named attribute`() = runTest {
        parseQQuery("""name=="x";street[city.name]=="Berlin"""").shouldSucceedWith {
            it.checkLanguageTags(setOf("street"), APIC_COMPOUND_CONTEXTS).shouldFailWith { error ->
                error is BadRequestDataException &&
                    error.message == invalidLanguageTagInQQueryMessage("street[city.name]")
            }
        }
    }
}
