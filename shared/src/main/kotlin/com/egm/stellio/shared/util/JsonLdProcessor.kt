package com.egm.stellio.shared.util

import com.apicatalog.jsonld.Document
import com.apicatalog.jsonld.Options
import com.apicatalog.jsonld.compaction.Compaction
import com.apicatalog.jsonld.context.Context
import com.apicatalog.jsonld.context.ContextBuilder
import com.apicatalog.jsonld.expansion.Expansion
import com.apicatalog.jsonld.lang.Keywords
import com.apicatalog.jsonld.loader.DocumentLoader
import com.apicatalog.jsonld.loader.HttpLoader
import com.apicatalog.jsonld.loader.LoaderException
import com.apicatalog.jsonld.runtime.Execution
import java.net.URI
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap

/**
 * Expands and compacts JSON-LD documents against cached [Context]s, resolved once per list of contexts.
 *
 * titanium-json-ld only caches fetched context documents, its JsonLd entry point rebuilds the active context on
 * every call, which is costly. Same steps as its Expander and Compactor, without a base URI.
 */
internal object JsonLdProcessor {

    private const val DOCUMENT_CACHE_CAPACITY = 256
    private const val LOAD_FACTOR = 0.75f

    private val httpLoader: DocumentLoader =
        HttpLoader.create { _, reader -> mapper.readValue(reader, Any::class.java) }

    // only read when resolving an active context, so contention is not a concern
    private val documentCache: MutableMap<URI, Document> = Collections.synchronizedMap(
        object : LinkedHashMap<URI, Document>(DOCUMENT_CACHE_CAPACITY, LOAD_FACTOR, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<URI, Document>) =
                size > DOCUMENT_CACHE_CAPACITY
        }
    )

    // terms not found in the contexts and null values are dropped by design, do not log them
    private val options = Options
        .with { uri, loaderOptions -> documentCache[uri] ?: fetch(uri, loaderOptions).also { documentCache[uri] = it } }
        .processingPolicy(Options.ProcessingPolicy.Ignore)

    // Only a handful of distinct context lists are used in a deployment, but they are chosen by the clients:
    // the cache is cleared when it is full, as a LRU cache would need a lock on every read
    internal const val ACTIVE_CONTEXT_CACHE_CAPACITY = 256
    internal val activeContextCache = ConcurrentHashMap<List<String>, Context>()

    private val emptyContext = buildContext(emptyList())

    /**
     * Load a context without using the cache.
     */
    fun loadContext(context: URI): Document =
        httpLoader.loadDocument(context, DocumentLoader.Options(false, null, null))

    /**
     * Remove a context from the caches, return false if it was not cached.
     */
    fun evict(context: URI): Boolean {
        // the document may have been evicted from its cache while active contexts built from it are still there
        val isDocumentCached = documentCache.remove(context) != null
        val isActiveContextCached = activeContextCache.keys.removeIf { context.toString() in it }
        return isDocumentCached || isActiveContextCached
    }

    private fun fetch(uri: URI, loaderOptions: DocumentLoader.Options): Document =
        try {
            httpLoader.loadDocument(uri, loaderOptions)
        } catch (e: IllegalArgumentException) {
            // raised by the JDK HTTP client on an unsupported scheme, would not be seen as a loading failure
            throw LoaderException(uri, e)
        }

    fun expand(input: Any, contexts: List<String>): List<Any> =
        expand(input, activeContext(contexts))

    /**
     * Compact an expanded node. The result does not contain the @context.
     */
    fun compact(expanded: Map<String, Any>, contexts: List<String>): Map<String, Any> {
        val activeContext = activeContext(contexts)
        // as mandated by the compaction algorithm, start with an expansion to get a normalized input
        val compacted = Compaction.with(activeContext, options, Execution.create(options))
            .compactArrays(true)
            .compact(expand(expanded, emptyContext))
        return compacted as? Map<String, Any> ?: emptyMap()
    }

    private fun expand(input: Any, activeContext: Context): List<Any> {
        val params = Expansion.Params(false, false, null, options, Execution.create(options))
        val expanded = Expansion.expand(activeContext, input.toJsonTypes(), null, null, null, params)
        val nodes = (expanded as? Map<*, *>)?.takeIf { it.size == 1 }?.get(Keywords.GRAPH) ?: expanded
        return when (nodes) {
            null -> emptyList()
            is Collection<*> -> nodes.filterNotNull()
            else -> listOf(nodes)
        }
    }

    // titanium only knows the JSON types, other ones (URI, ZonedDateTime, ...) have to be serialized first
    private fun Any.toJsonTypes(): Any =
        if (hasOnlyJsonTypes(this)) this
        else mapper.readValue(mapper.writeValueAsString(this), Any::class.java)

    private fun hasOnlyJsonTypes(value: Any?): Boolean =
        when (value) {
            null, is String, is Number, is Boolean -> true
            is Map<*, *> -> value.all { (key, member) -> key is String && hasOnlyJsonTypes(member) }
            is Collection<*> -> value.all(::hasOnlyJsonTypes)
            else -> false
        }

    // not using computeIfAbsent as it would hold a lock on the cache while fetching the contexts
    private fun activeContext(contexts: List<String>): Context =
        activeContextCache[contexts] ?: buildContext(contexts).also {
            if (activeContextCache.size >= ACTIVE_CONTEXT_CACHE_CAPACITY) activeContextCache.clear()
            activeContextCache[contexts] = it
        }

    // the inverse context is otherwise lazily added by the first compaction: do it before sharing the context
    private fun buildContext(contexts: List<String>): Context =
        ContextBuilder.create(options.loader(), options.droppedNodes(), Execution.create(options))
            .init(options.mode(), null, null)
            .addContext(contexts, null)
            .build()
            .apply { createInverseContext() }
}
