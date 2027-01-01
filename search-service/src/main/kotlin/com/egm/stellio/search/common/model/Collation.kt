package com.egm.stellio.search.common.model

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensureNotNull
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidCollationMessage
import java.util.Locale

/**
 * An ICU collation, as defined in TS 104 175 §7.6.2.3, identified by a language tag (RFC 6067).
 */
@ConsistentCopyVisibility
data class Collation private constructor(val tag: String) {

    /**
     * Name of the collation in the database, following the naming of the ICU collations provided by PostgreSQL.
     * Safe to embed in SQL: a well-formed tag only has letters, digits and hyphens.
     */
    val sqlName: String = "$tag-x-icu"

    companion object {
        val ROOT = Collation("und")

        fun parse(tag: String): Either<APIException, Collation> = either {
            val canonicalTag = runCatching { Locale.Builder().setLanguageTag(tag).build().toLanguageTag() }
                .getOrNull()
                .takeIf { tag.isNotEmpty() }
            ensureNotNull(canonicalTag) { BadRequestDataException(invalidCollationMessage(tag)) }
            Collation(canonicalTag)
        }
    }
}
