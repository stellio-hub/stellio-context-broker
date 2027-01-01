package com.egm.stellio.search.common.model

import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidCollationMessage
import com.egm.stellio.shared.util.shouldFailWith
import com.egm.stellio.shared.util.shouldSucceedWith
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource

class CollationTests {

    @ParameterizedTest
    @CsvSource(
        "sv, sv, sv-x-icu",
        "SV-se, sv-SE, sv-SE-x-icu",
        "und-u-kn, und-u-kn, und-u-kn-x-icu",
        "und-u-KF-Upper, und-u-kf-upper, und-u-kf-upper-x-icu",
        "de-u-co-phonebk, de-u-co-phonebk, de-u-co-phonebk-x-icu"
    )
    fun `parse should accept a well-formed language tag`(tag: String, expectedTag: String, expectedSqlName: String) {
        Collation.parse(tag).shouldSucceedWith {
            assertEquals(expectedTag, it.tag)
            assertEquals(expectedSqlName, it.sqlName)
        }
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            "", " ", "!invalid!", "abcdefghij", "sv_SE", "sv'", "sv\"", "sv;--"
        ]
    )
    fun `parse should reject an ill-formed language tag`(tag: String) {
        Collation.parse(tag).shouldFailWith {
            it is BadRequestDataException && it.message == invalidCollationMessage(tag)
        }
    }
}
