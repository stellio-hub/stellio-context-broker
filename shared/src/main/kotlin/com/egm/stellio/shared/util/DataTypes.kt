package com.egm.stellio.shared.util

import com.egm.stellio.shared.model.JSONLD_CONTEXT_KW
import com.egm.stellio.shared.model.NGSILD_SYSTEM_GENERATED_TERMS
import com.fasterxml.jackson.annotation.JsonInclude
import org.springframework.http.MediaType
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.cfg.EnumFeature.FAIL_ON_NUMBERS_FOR_ENUMS
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.jacksonMapperBuilder

// regroups utils function specific to data types defined in TS 104 175 §5.2.6
object DataTypes {

    // unknown properties are not allowed (in contrast to entities)
    val mapper: JsonMapper =
        jacksonMapperBuilder()
            .changeDefaultPropertyInclusion { incl -> incl.withValueInclusion(JsonInclude.Include.NON_NULL) }
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true)
            .enable(FAIL_ON_NUMBERS_FOR_ENUMS)
            .findAndAddModules()
            .build()

    inline fun <reified T> deserializeAs(content: String): T =
        mapper.readValue(content, T::class.java)

    fun serialize(input: Any?): String =
        mapper.writeValueAsString(input)

    inline fun <reified T> convertTo(input: Any): T =
        mapper.convertValue(input, T::class.java)

    inline fun <reified T> convertToList(input: String): List<T> =
        mapper.readValue(
            input,
            mapper.typeFactory.constructCollectionType(List::class.java, T::class.java)
        )

    fun toFinalRepresentation(
        dataType: Map<String, Any>,
        mediaType: MediaType = JSON_LD_MEDIA_TYPE,
        includeSysAttrs: Boolean = false
    ): Map<String, Any> =
        dataType.let {
            if (mediaType == MediaType.APPLICATION_JSON)
                it.minus(JSONLD_CONTEXT_KW)
            else it
        }.let {
            if (!includeSysAttrs)
                it.minus(NGSILD_SYSTEM_GENERATED_TERMS)
            else it
        }
}

fun Map<String, Any>.toFinalRepresentation(
    mediaType: MediaType = JSON_LD_MEDIA_TYPE,
    includeSysAttrs: Boolean = false
): Map<String, Any> =
    DataTypes.toFinalRepresentation(this, mediaType, includeSysAttrs)
