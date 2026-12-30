package com.egm.stellio.search.csr.util

import com.egm.stellio.search.temporal.model.TemporalPagination
import com.egm.stellio.search.temporal.model.TemporalQuery
import org.springframework.web.util.UriComponentsBuilder
import org.springframework.web.util.UriUtils
import java.nio.charset.StandardCharsets.UTF_8

// a header can contain several links, and the target of a link can contain commas
private val linkRegex = """<([^>]*)>[^<]*?;\s*rel="?([^",;]+)""".toRegex(RegexOption.IGNORE_CASE)

fun getTemporalPagination(links: List<String>): TemporalPagination {
    val remote = parseRemoteOffsets(links)
    return TemporalPagination(
        offsetBefore = remote.firstOrNull { it.first == "intervalbefore" }?.second,
        offsetAfter = remote.firstOrNull { it.first == "intervalafter" }?.second
    )
}

fun Iterable<TemporalPagination>.mergeTemporalPagination(query: TemporalQuery): TemporalPagination {
    fun nearest(offsets: List<Long>, increasing: Boolean): Long? = offsets
        .filter { if (increasing) it > query.offsetN else it < query.offsetN }
        .let { if (increasing) it.minOrNull() else it.maxOrNull() }

    return TemporalPagination(
        offsetBefore = nearest(mapNotNull { it.offsetBefore }, query.hasLastN()),
        offsetAfter = nearest(mapNotNull { it.offsetAfter }, !query.hasLastN())
    )
}

private fun parseRemoteOffsets(headers: List<String>): List<Pair<String, Long>> = headers.flatMap { header ->
    linkRegex.findAll(header).toList().flatMap { link ->
        runCatching {
            val offset = UriComponentsBuilder.fromUriString(link.groupValues[1]).build().queryParams.getFirst("offsetN")
                ?.let { UriUtils.decode(it, UTF_8) }
                ?.toLongOrNull()?.takeIf { it >= 0 }
            if (offset == null) emptyList()
            else link.groupValues[2].split(" ").map { it.lowercase() to offset }
        }.getOrDefault(emptyList())
    }
}
