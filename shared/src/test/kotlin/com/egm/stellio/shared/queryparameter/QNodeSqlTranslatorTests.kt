package com.egm.stellio.shared.queryparameter

import com.egm.stellio.shared.model.JSONLD_ID_KW
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.model.NGSILD_DEFAULT_VOCAB
import com.egm.stellio.shared.model.NGSILD_JSONPROPERTY_JSON
import com.egm.stellio.shared.model.NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP
import com.egm.stellio.shared.model.NGSILD_LISTPROPERTY_VALUE_LIST
import com.egm.stellio.shared.model.NGSILD_LISTRELATIONSHIP_OBJECT_LIST
import com.egm.stellio.shared.model.NGSILD_PROPERTY_VALUE
import com.egm.stellio.shared.model.NGSILD_RELATIONSHIP_OBJECT
import com.egm.stellio.shared.model.NGSILD_VOCABPROPERTY_VOCAB
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.INCOMING_IRI
import com.egm.stellio.shared.util.INCOMING_TERM
import com.egm.stellio.shared.util.TEMPERATURE_IRI
import com.egm.stellio.shared.util.TEMPERATURE_TERM
import com.egm.stellio.shared.util.removeNoise
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class QNodeSqlTranslatorTests {

    private fun buildSql(
        raw: String,
        jsonKeys: Set<String> = emptySet(),
        expandValues: Set<String> = emptySet(),
        langProperties: Set<String> = emptySet()
    ): String {
        val node = parseQQuery(raw).getOrNull()!!
        return node.toSqlJsonPath(jsonKeys, expandValues, langProperties, APIC_COMPOUND_CONTEXTS)
    }

    // jsonpath parameter placeholders — must not be interpolated by Kotlin
    private val valuePh = $$"$value"
    private val minPh = $$"$min"
    private val maxPh = $$"$max"
    private val langPh = $$"$lang"

    // shared jsonpath segments built from the same NGSI-LD constants as the production code
    private val incomingPropertyPath =
        """$."$INCOMING_IRI"."$NGSILD_PROPERTY_VALUE"."$JSONLD_VALUE_KW""""
    private val incomingRelPath =
        """$."$INCOMING_IRI"."$NGSILD_RELATIONSHIP_OBJECT"[*]."$JSONLD_ID_KW""""
    private val incomingVocabPath =
        """$."$INCOMING_IRI"."$NGSILD_VOCABPROPERTY_VOCAB"[*]."$JSONLD_ID_KW""""
    private val incomingLangMapPath =
        """$."$INCOMING_IRI"."$NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP"[*]."$JSONLD_VALUE_KW""""
    private val incomingListPropertyPath =
        """$."$INCOMING_IRI"."$NGSILD_LISTPROPERTY_VALUE_LIST"."@list"."$JSONLD_VALUE_KW""""
    private val incomingListRelationshipPath =
        """$."$INCOMING_IRI"."$NGSILD_LISTRELATIONSHIP_OBJECT_LIST"."@list".""" +
            """"$NGSILD_RELATIONSHIP_OBJECT"[*]."$JSONLD_ID_KW""""
    private val incomingLangFilterPath =
        """$."$INCOMING_IRI"."$NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP"[*]"""
    private val incomingJsonKeyPath =
        """$."$INCOMING_IRI"."$NGSILD_JSONPROPERTY_JSON"."$JSONLD_VALUE_KW"."$TEMPERATURE_TERM""""
    private val temperaturePropertyPath =
        """$."$TEMPERATURE_IRI"."$NGSILD_PROPERTY_VALUE"."$JSONLD_VALUE_KW""""
    private val temperatureListPropertyPath =
        """$."$TEMPERATURE_IRI"."$NGSILD_LISTPROPERTY_VALUE_LIST"."@list"."$JSONLD_VALUE_KW""""

    private fun exists(path: String) =
        """jsonb_path_exists(entity_payload.payload, '$path')"""

    private fun existsWhere(path: String, filter: String, params: String) =
        """jsonb_path_exists(entity_payload.payload, '$path ? ($filter)', '$params')"""

    @Test
    fun `toSqlJsonPath should generate EXISTS check against entity_payload for a simple attribute`() {
        assertEquals(
            exists("""$."$INCOMING_IRI""""),
            buildSql(INCOMING_TERM)
        )
    }

    @Test
    fun `toSqlJsonPath should generate NOT EXISTS for negated attribute`() {
        assertEquals(
            """NOT (${exists("""$."$INCOMING_IRI"""")})""",
            buildSql("!$INCOMING_TERM")
        )
    }

    @Test
    fun `toSqlJsonPath should generate AND clause for semicolon operator`() {
        val incomingOpenSql = """
            (${existsWhere(incomingPropertyPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingLangMapPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingListPropertyPath, """@ == $valuePh""", """{"value": "open"}""")})
        """
        val temperatureGt0Sql = """
            (${existsWhere(temperaturePropertyPath, """@ > $valuePh""", """{"value": 0}""")} OR
                ${existsWhere(temperatureListPropertyPath, """@ > $valuePh""", """{"value": 0}""")})
        """
        assertEquals(
            "($incomingOpenSql) AND ($temperatureGt0Sql)".removeNoise(),
            buildSql("$INCOMING_TERM==\"open\";$TEMPERATURE_TERM>0").removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should generate OR clause for pipe operator`() {
        val incomingOpenSql = """
            (${existsWhere(incomingPropertyPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingLangMapPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingListPropertyPath, """@ == $valuePh""", """{"value": "open"}""")})
        """
        val temperatureGt0Sql = """
            (${existsWhere(temperaturePropertyPath, """@ > $valuePh""", """{"value": 0}""")} OR
                ${existsWhere(temperatureListPropertyPath, """@ > $valuePh""", """{"value": 0}""")})
        """
        assertEquals(
            "($incomingOpenSql) OR ($temperatureGt0Sql)".removeNoise(),
            buildSql("$INCOMING_TERM==\"open\"|$TEMPERATURE_TERM>0").removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should generate numeric comparison using hasValue`() {
        val expected = """
            (${existsWhere(temperaturePropertyPath, """@ == $valuePh""", """{"value": 42}""")} OR
                ${existsWhere(temperatureListPropertyPath, """@ == $valuePh""", """{"value": 42}""")})
        """
        assertEquals(expected.removeNoise(), buildSql("$TEMPERATURE_TERM==42").removeNoise())
    }

    @Test
    fun `toSqlJsonPath should generate string comparison targeting both hasValue and language map`() {
        val expected = """
            (${existsWhere(incomingPropertyPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingLangMapPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingListPropertyPath, """@ == $valuePh""", """{"value": "open"}""")})
        """
        assertEquals(expected.removeNoise(), buildSql("$INCOMING_TERM==\"open\"").removeNoise())
    }

    @Test
    fun `toSqlJsonPath should generate URI comparison targeting relationship, property, and vocab paths`() {
        val uri = "urn:ngsi-ld:BeeHive:001"
        val params = """{"value": "$uri"}"""
        val expected = """
            (${existsWhere(incomingRelPath, """@ == $valuePh""", params)} OR
                ${existsWhere(incomingPropertyPath, """@ == $valuePh""", params)} OR
                ${existsWhere(incomingVocabPath, """@ == $valuePh""", params)} OR
                ${existsWhere(incomingLangMapPath, """@ == $valuePh""", params)} OR
                ${existsWhere(incomingListPropertyPath, """@ == $valuePh""", params)} OR
                ${existsWhere(incomingListRelationshipPath, """@ == $valuePh""", params)})
            """
        assertEquals(expected.removeNoise(), buildSql("""$INCOMING_TERM=="$uri"""").removeNoise())
    }

    @Test
    fun `toSqlJsonPath should generate range comparison`() {
        val expected = """
            (${existsWhere(
            temperaturePropertyPath,
            """@ >= $minPh && @ <= $maxPh""",
            """{"min": 10, "max": 20}"""
        )} OR ${existsWhere(
            temperatureListPropertyPath,
            """@ >= $minPh && @ <= $maxPh""",
            """{"min": 10, "max": 20}"""
        )})
        """
        assertEquals(expected.removeNoise(), buildSql("$TEMPERATURE_TERM==10..20").removeNoise())
    }

    @Test
    fun `toSqlJsonPath should generate boolean comparison`() {
        val activePath =
            """$."https://uri.etsi.org/ngsi-ld/default-context/active"."$NGSILD_PROPERTY_VALUE"."$JSONLD_VALUE_KW""""
        val activeListPath =
            """$."https://uri.etsi.org/ngsi-ld/default-context/active"."$NGSILD_LISTPROPERTY_VALUE_LIST"."@list"."$JSONLD_VALUE_KW""""
        val expected = """(${exists("""$activePath ? (@ == true)""")} OR """ +
            """${exists("""$activeListPath ? (@ == true)""")})"""
        assertEquals(expected, buildSql("active==true"))
    }

    @Test
    fun `toSqlJsonPath should generate list comparison using inline filter`() {
        val expected = """
            (${exists("""$temperaturePropertyPath ? (@ == 10 || @ == 20 || @ == 30)""")} OR
                ${exists("""$temperatureListPropertyPath ? (@ == 10 || @ == 20 || @ == 30)""")})
        """
        assertEquals(expected.removeNoise(), buildSql("$TEMPERATURE_TERM==10,20,30").removeNoise())
    }

    @Test
    fun `toSqlJsonPath should generate NEQ range as attribute existence and not in range`() {
        val inRange = """
            (${existsWhere(
            temperaturePropertyPath,
            """@ >= $minPh && @ <= $maxPh""",
            """{"min": 10, "max": 20}"""
        )} OR ${existsWhere(
            temperatureListPropertyPath,
            """@ >= $minPh && @ <= $maxPh""",
            """{"min": 10, "max": 20}"""
        )})
        """
        assertEquals(
            """(${exists("""$."$TEMPERATURE_IRI"""")}) AND NOT (${inRange.removeNoise()})""".removeNoise(),
            buildSql("$TEMPERATURE_TERM!=10..20").removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should generate NEQ single value as attribute existence and no equal value`() {
        val eqSql = """
            (${existsWhere(incomingPropertyPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingLangMapPath, """@ == $valuePh""", """{"value": "open"}""")} OR
                ${existsWhere(incomingListPropertyPath, """@ == $valuePh""", """{"value": "open"}""")})
        """
        assertEquals(
            """(${exists("""$."$INCOMING_IRI"""")}) AND NOT ($eqSql)""".removeNoise(),
            buildSql("$INCOMING_TERM!=\"open\"").removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should generate NEQ list as attribute existence and none of the values`() {
        val equalToAnyValue = """
            (${exists("""$temperaturePropertyPath ? (@ == 10 || @ == 20)""")} OR
                ${exists("""$temperatureListPropertyPath ? (@ == 10 || @ == 20)""")})
        """
        assertEquals(
            """(${exists("""$."$TEMPERATURE_IRI"""")}) AND NOT (${equalToAnyValue.removeNoise()})""".removeNoise(),
            buildSql("$TEMPERATURE_TERM!=10,20").removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should guard NEQ with the existence of the language tag`() {
        val eqSql = existsWhere(
            incomingLangFilterPath,
            """@."@language" == $langPh && @."@value" == $valuePh""",
            """{"lang": "en", "value": "hello"}"""
        )
        val guard = existsWhere(incomingLangFilterPath, """@."@language" == $langPh""", """{"lang": "en"}""")
        assertEquals(
            "($guard) AND NOT ($eqSql)".removeNoise(),
            buildSql("""$INCOMING_TERM[en]!="hello"""", langProperties = setOf(INCOMING_TERM)).removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should generate language tag comparison using hasLanguageMap path`() {
        assertEquals(
            existsWhere(
                incomingLangFilterPath,
                """@."@language" == $langPh && @."@value" == $valuePh""",
                """{"lang": "en", "value": "hello"}"""
            ).removeNoise(),
            buildSql("""$INCOMING_TERM[en]=="hello"""", langProperties = setOf(INCOMING_TERM)).removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should escape single quotes in the value of a language tag comparison`() {
        listOf("==", "!=").forEach { operator ->
            val sql = buildSql("""$INCOMING_TERM[en]$operator"l'eau"""", langProperties = setOf(INCOMING_TERM))
            assertTrue(sql.contains("""'{"lang": "en", "value": "l''eau"}'"""), sql)
        }
    }

    @Test
    fun `toSqlJsonPath should match the value without a language for the @none language tag`() {
        assertEquals(
            existsWhere(
                incomingLangFilterPath,
                """!exists(@."@language") && @."@value" == $valuePh""",
                """{"lang": "@none", "value": "hello"}"""
            ).removeNoise(),
            buildSql("""$INCOMING_TERM[@none]=="hello"""", langProperties = setOf(INCOMING_TERM)).removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should not expand trailing path for jsonKeys attributes`() {
        assertEquals(
            existsWhere(incomingJsonKeyPath, """@ == $valuePh""", """{"value": 42}"""),
            buildSql("$INCOMING_TERM[$TEMPERATURE_TERM]==42", jsonKeys = setOf(INCOMING_TERM))
        )
    }

    @Test
    fun `toSqlJsonPath should expand comparison value for expandValues attributes`() {
        val params = """{"value": "$BEEHIVE_IRI"}"""
        val expected = """
            (${existsWhere(incomingRelPath, """@ == $valuePh""", params)} OR
            ${existsWhere(incomingPropertyPath, """@ == $valuePh""", params)} OR
            ${existsWhere(incomingVocabPath, """@ == $valuePh""", params)} OR
            ${existsWhere(incomingLangMapPath, """@ == $valuePh""", params)} OR
            ${existsWhere(incomingListPropertyPath, """@ == $valuePh""", params)} OR
            ${existsWhere(incomingListRelationshipPath, """@ == $valuePh""", params)})
        """.trimIndent()
        assertEquals(
            expected.removeNoise(),
            buildSql("$INCOMING_TERM==\"BeeHive\"", expandValues = setOf(INCOMING_TERM)).removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should expand quoted and unquoted list values the same way for expandValues attributes`() {
        assertEquals(
            buildSql("$INCOMING_TERM==BeeHive,Apiary", expandValues = setOf(INCOMING_TERM)),
            buildSql("""$INCOMING_TERM=="BeeHive","Apiary"""", expandValues = setOf(INCOMING_TERM))
        )
        assertEquals(
            exists("""$incomingVocabPath ? (@ == "$BEEHIVE_IRI" || @ == "$APIARY_IRI")"""),
            buildSql("""$INCOMING_TERM=="BeeHive","Apiary"""", expandValues = setOf(INCOMING_TERM))
                .split(" OR ")[2]
        )
    }

    @Test
    fun `toSqlJsonPath should expand compact IRIs and keep absolute IRIs for expandValues attributes`() {
        assertEquals(
            exists("""$incomingVocabPath ? (@ == "https://uri.etsi.org/ngsi-ld/Foo" || @ == "urn:ngsi-ld:Bar")"""),
            buildSql("$INCOMING_TERM==ngsi-ld:Foo,urn:ngsi-ld:Bar", expandValues = setOf(INCOMING_TERM))
                .split(" OR ")[2]
        )
        assertTrue(
            buildSql("$INCOMING_TERM==ngsi-ld:Foo", expandValues = setOf(INCOMING_TERM))
                .contains(""""value": "https://uri.etsi.org/ngsi-ld/Foo"""")
        )
    }

    @Test
    fun `toSqlJsonPath should escape single quotes in attribute paths`() {
        val escapedKeyPath = """$."$INCOMING_IRI"."$NGSILD_JSONPROPERTY_JSON"."$JSONLD_VALUE_KW"."a''b""""
        assertEquals(
            existsWhere(escapedKeyPath, """@ == $valuePh""", """{"value": 12}"""),
            buildSql("$INCOMING_TERM[a'b]==12", jsonKeys = setOf(INCOMING_TERM))
        )
    }

    @Test
    fun `toSqlJsonPath should not consider a partially valid language tag as a language tag`() {
        // Locale.forLanguageTag("en-'x") is en, the tag must not be embedded unescaped in the SQL
        val sql = buildSql("""$INCOMING_TERM[en-'x]!="hello"""")
        assertFalse(sql.contains("@language"))
        assertFalse(sql.contains("en-'x"))
    }

    @Test
    fun `toSqlJsonPath should generate like_regex comparison for LIKE_REGEX operator`() {
        val expected = """(${exists("""$incomingPropertyPath ? (@ like_regex "test.*")""")} OR """ +
            """${exists("""$incomingLangMapPath ? (@ like_regex "test.*")""")} OR """ +
            """${exists("""$incomingListPropertyPath ? (@ like_regex "test.*")""")})"""
        assertEquals(expected.removeNoise(), buildSql("""$INCOMING_TERM~="test.*"""").removeNoise())
    }

    @Test
    fun `toSqlJsonPath should generate NOT like_regex for NOT_LIKE_REGEX operator`() {
        val expected = """
            NOT (${exists("""$incomingPropertyPath ? (@ like_regex "test.*")""")} OR
                ${exists("""$incomingLangMapPath ? (@ like_regex "test.*")""")} OR
                ${exists("""$incomingListPropertyPath ? (@ like_regex "test.*")""")})
        """
        assertEquals(expected.removeNoise(), buildSql("""$INCOMING_TERM!~="test.*"""").removeNoise())
    }

    @Test
    fun `toSqlJsonPath should only match the Property value when the attribute has a trailing path`() {
        val incomingValuePath = """$."$INCOMING_IRI"."$NGSILD_PROPERTY_VALUE""""
        val regex = """(@ like_regex "test.*")"""
        val path = """$incomingValuePath."${NGSILD_DEFAULT_VOCAB}en".**{0 to 1}."$JSONLD_VALUE_KW" ? $regex"""
        assertEquals(
            "(${exists(path)})".removeNoise(),
            buildSql("""$INCOMING_TERM[en]~="test.*"""").removeNoise()
        )
    }

    @Test
    fun `toSqlJsonPath should guard NEQ range filter for jsonKeys attribute with the existence of the key`() {
        val inRange = existsWhere(incomingJsonKeyPath, """@ >= $minPh && @ <= $maxPh""", """{"min": 10, "max": 20}""")
        assertEquals(
            "(${exists(incomingJsonKeyPath)}) AND NOT ($inRange)",
            buildSql("$INCOMING_TERM[$TEMPERATURE_TERM]!=10..20", jsonKeys = setOf(INCOMING_TERM))
        )
    }
}
