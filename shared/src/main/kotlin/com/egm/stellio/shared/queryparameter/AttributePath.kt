package com.egm.stellio.shared.queryparameter

import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.JSONLD_ID_KW
import com.egm.stellio.shared.model.JSONLD_JSON_KW
import com.egm.stellio.shared.model.JSONLD_LANGUAGE_KW
import com.egm.stellio.shared.model.JSONLD_NONE_KW
import com.egm.stellio.shared.model.JSONLD_TYPE_KW
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.model.NGSILD_CREATED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_DATASET_ID_IRI
import com.egm.stellio.shared.model.NGSILD_DELETED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_JSONPROPERTY_JSON
import com.egm.stellio.shared.model.NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP
import com.egm.stellio.shared.model.NGSILD_LISTPROPERTY_VALUE_LIST
import com.egm.stellio.shared.model.NGSILD_LISTRELATIONSHIP_OBJECT_LIST
import com.egm.stellio.shared.model.NGSILD_MODIFIED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_OBSERVED_AT_IRI
import com.egm.stellio.shared.model.NGSILD_PROPERTY_VALUE
import com.egm.stellio.shared.model.NGSILD_RELATIONSHIP_OBJECT
import com.egm.stellio.shared.model.NGSILD_TYPE_TERM
import com.egm.stellio.shared.model.NGSILD_VALUE_TYPE_IRI
import com.egm.stellio.shared.model.NGSILD_VOCABPROPERTY_VOCAB
import com.egm.stellio.shared.util.JsonLdUtils
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.escapeSingleQuotes
import java.util.Locale

private const val LANGUAGE_WILDCARD = "*"
private val languageTagSyntax = Regex("^[A-Za-z0-9]{1,8}(-[A-Za-z0-9]{1,8})*$")

data class AttributePath(
    val term: String,
    val contexts: List<String>,
    val jsonKeys: Set<String> = emptySet(),
    val expandValues: Set<String> = emptySet(),
    val langProperties: Set<String> = emptySet()
) {
    val compactMainAttr: String = term.substringBefore("[").substringBefore(".").trim()
    val isJsonKeysAttribute: Boolean = compactMainAttr in jsonKeys

    val mainPath: List<ExpandedTerm> = term.substringBefore("[").split(".")
        .map { JsonLdUtils.expandJsonLdTerm(it, contexts) }

    // valueType is coerced to a URI by the core context, so its query values are always expanded
    private val targetsValueType: Boolean = mainPath.size > 1 && mainPath.last() == NGSILD_VALUE_TYPE_IRI
    val isExpandValuesAttribute: Boolean = compactMainAttr in expandValues || targetsValueType

    private val isLangPropertiesAttribute: Boolean =
        langProperties.any { JsonLdUtils.expandJsonLdTerm(it, contexts) == mainPath.last() }

    val languageTag: String?
    val trailingPath: List<ExpandedTerm>
    val hasInvalidLanguageTag: Boolean

    init {
        val bracketContent = term.substringAfter('[', "").substringBefore(']')
        val isLanguageTag = term.contains("[") && isLangPropertiesAttribute
        // the wildcard (attr[*]) stands for any language: no target language, the target element is the attribute
        languageTag = bracketContent.takeIf {
            isLanguageTag && (it == JSONLD_NONE_KW || it != LANGUAGE_WILDCARD && isValidLanguageTag(it))
        }
        hasInvalidLanguageTag = isLanguageTag && languageTag == null && bracketContent != LANGUAGE_WILDCARD
        trailingPath = when {
            !term.contains("[") || isLanguageTag -> emptyList()
            isJsonKeysAttribute -> bracketContent.split(".")
            else -> bracketContent.split(".").map { JsonLdUtils.expandJsonLdTerm(it, contexts) }
        }
    }

    fun buildJsonBPropertyPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        val trailingPathString = trailingPath.toQuotedJsonPath()
        return when {
            term == "id" -> """$."$JSONLD_ID_KW""""
            term == "type" -> """$."@type"[*]"""
            mainPath.last() == NGSILD_MODIFIED_AT_IRI ||
                mainPath.last() == NGSILD_CREATED_AT_IRI ||
                mainPath.last() == NGSILD_DELETED_AT_IRI ||
                mainPath.last() == NGSILD_OBSERVED_AT_IRI -> """$.$mainPathString."$JSONLD_VALUE_KW""""
            mainPath.size > 1 && trailingPath.isEmpty() ->
                """$.$mainPathString.**{0 to 2}."$JSONLD_VALUE_KW""""
            mainPath.size > 1 ->
                """$.$mainPathString.**{0 to 2}.$trailingPathString.**{0 to 1}."$JSONLD_VALUE_KW""""
            trailingPath.isEmpty() ->
                """$.$mainPathString."$NGSILD_PROPERTY_VALUE"."$JSONLD_VALUE_KW""""
            else ->
                """$.$mainPathString."$NGSILD_PROPERTY_VALUE".$trailingPathString.**{0 to 1}."$JSONLD_VALUE_KW""""
        }
    }

    fun buildJsonBListPropertyPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        return if (mainPath.size > 1)
            """$.$mainPathString.**{0 to 2}."$NGSILD_LISTPROPERTY_VALUE_LIST"."@list"."$JSONLD_VALUE_KW""""
        else
            """$.$mainPathString."$NGSILD_LISTPROPERTY_VALUE_LIST"."@list"."$JSONLD_VALUE_KW""""
    }

    fun buildJsonBRelationshipPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        // datasetId and valueType target a URI value but have no hasObject path and cannot have a trailing path
        return if (mainPath.size > 1 && mainPath.last() != NGSILD_DATASET_ID_IRI && !targetsValueType)
            """$.$mainPathString.**{0 to 2}."$NGSILD_RELATIONSHIP_OBJECT"[*]."$JSONLD_ID_KW""""
        else if (mainPath.size > 1)
            """$.$mainPathString.**{0 to 2}."$JSONLD_ID_KW""""
        else
            """$.$mainPathString."$NGSILD_RELATIONSHIP_OBJECT"[*]."$JSONLD_ID_KW""""
    }

    fun buildJsonBListRelationshipPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        return if (mainPath.size > 1)
            """$.$mainPathString.**{0 to 2}."$NGSILD_LISTRELATIONSHIP_OBJECT_LIST"."@list".""" +
                """"$NGSILD_RELATIONSHIP_OBJECT"[*]."$JSONLD_ID_KW""""
        else
            """$.$mainPathString."$NGSILD_LISTRELATIONSHIP_OBJECT_LIST"."@list".""" +
                """"$NGSILD_RELATIONSHIP_OBJECT"[*]."$JSONLD_ID_KW""""
    }

    fun buildJsonBVocabPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        return if (mainPath.size > 1)
            """$.$mainPathString.**{0 to 2}."$NGSILD_VOCABPROPERTY_VOCAB"[*]."$JSONLD_ID_KW""""
        else
            """$.$mainPathString."$NGSILD_VOCABPROPERTY_VOCAB"[*]."$JSONLD_ID_KW""""
    }

    fun buildJsonBLanguageMapPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        return if (mainPath.size > 1)
            """$.$mainPathString.**{0 to 2}."$NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP"[*]."$JSONLD_VALUE_KW""""
        else
            """$.$mainPathString."$NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP"[*]."$JSONLD_VALUE_KW""""
    }

    fun buildJsonBLanguageMapFilterPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        return if (mainPath.size > 1)
            """$.$mainPathString.**{0 to 2}."$NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP"[*]"""
        else
            """$.$mainPathString."$NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP"[*]"""
    }

    fun buildJsonBJsonPropertyPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        val keyPath = trailingPath.toQuotedJsonPath()
        return """$.$mainPathString."$NGSILD_JSONPROPERTY_JSON"."$JSONLD_VALUE_KW".$keyPath"""
    }

    fun buildJsonBExistsPath(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        return """$.$mainPathString"""
    }

    /**
     * The first instance of the attribute, or the first value targeted by the path, as expected by the
     * entity_ordering_key SQL function.
     */
    fun buildSqlOrderingInstance(): String {
        val mainPathString = mainPath.toQuotedJsonPath()
        return when {
            term == NGSILD_TYPE_TERM -> "entity_payload.payload -> '$JSONLD_TYPE_KW'"
            languageTag != null -> {
                val languageMapPath = """$.$mainPathString[*]."$NGSILD_LANGUAGEPROPERTY_LANGUAGEMAP"[*]"""
                queryFirstSql("$languageMapPath ? (${languageCondition()})", """{"lang": "$languageTag"}""")
            }
            // the raw JSON value is wrapped to not be mixed up with an expanded one
            isJsonKeysAttribute && trailingPath.isNotEmpty() ->
                """
                (SELECT jsonb_build_object('$JSONLD_TYPE_KW', '$JSONLD_JSON_KW', '$JSONLD_VALUE_KW', value)
                FROM jsonb_path_query(entity_payload.payload, '${buildJsonBJsonPropertyPath()}') AS value LIMIT 1)
                """.trimIndent()
            trailingPath.isNotEmpty() ->
                queryFirstSql("""$.$mainPathString."$NGSILD_PROPERTY_VALUE".${trailingPath.toQuotedJsonPath()}""")
            else -> queryFirstSql("$.$mainPathString[*]")
        }
    }

    private fun queryFirstSql(jsonPath: String, params: String = "{}"): String =
        "jsonb_path_query_first(entity_payload.payload, '$jsonPath', '$params')"

    // in the expanded languageMap, the value of the @none key has no @language member
    internal fun languageCondition(): String =
        if (languageTag == JSONLD_NONE_KW) """!exists(@."$JSONLD_LANGUAGE_KW")"""
        else """@."$JSONLD_LANGUAGE_KW" == ${"$"}lang"""

    // forLanguageTag silently drops the ill-formed part of a tag (e.g. en-'x becomes en) and canonicalizes legacy
    // RFC 5646 tags (e.g. i-klingon becomes tlh), so the syntax is checked on the raw tag, which is embedded in SQL
    private fun isValidLanguageTag(tag: String): Boolean =
        languageTagSyntax.matches(tag) &&
            runCatching { Locale.forLanguageTag(tag).isO3Language.isNotEmpty() }.getOrDefault(false)

    // terms come from user input and the built paths are always embedded in a single-quoted SQL literal
    private fun List<ExpandedTerm>.toQuotedJsonPath(): String =
        this.joinToString(".") { serializeObject(it).escapeSingleQuotes() }
}
