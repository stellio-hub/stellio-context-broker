package com.egm.stellio.search.entity.model

import com.egm.stellio.search.common.model.OrderingParams
import com.egm.stellio.shared.model.AttributeProjection
import com.egm.stellio.shared.model.EntitySelector
import com.egm.stellio.shared.model.EntityTypeSelection
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.queryparameter.GeoQuery
import com.egm.stellio.shared.queryparameter.LinkedEntityQuery
import com.egm.stellio.shared.queryparameter.PaginationQuery
import com.egm.stellio.shared.queryparameter.QNode
import java.net.URI

sealed class EntitiesQuery(
    open val q: QNode?,
    open val scopeQ: String?,
    open val paginationQuery: PaginationQuery,
    open val attrs: Set<ExpandedTerm>,
    open val pick: List<AttributeProjection>,
    open val omit: List<AttributeProjection>,
    open val datasetId: Set<String>,
    open val geoQuery: GeoQuery?,
    open val linkedEntityQuery: LinkedEntityQuery?,
    open val local: Boolean = false,
    open val ordering: OrderingParams = OrderingParams(),
    open val contexts: List<String>,
    open val jsonKeys: Set<String>,
    open val expandValues: Set<String>,
    open val langProperties: Set<String>
)

data class EntitiesQueryFromGet(
    val ids: Set<URI> = emptySet(),
    val typeSelection: EntityTypeSelection? = null,
    val idPattern: String? = null,
    override val q: QNode? = null,
    override val scopeQ: String? = null,
    override val paginationQuery: PaginationQuery,
    override val attrs: Set<ExpandedTerm> = emptySet(),
    override val pick: List<AttributeProjection> = emptyList(),
    override val omit: List<AttributeProjection> = emptyList(),
    override val datasetId: Set<String> = emptySet(),
    override val geoQuery: GeoQuery? = null,
    override val linkedEntityQuery: LinkedEntityQuery? = null,
    override val local: Boolean = false,
    override val ordering: OrderingParams = OrderingParams(),
    override val contexts: List<String>,
    override val jsonKeys: Set<String> = emptySet(),
    override val expandValues: Set<String> = emptySet(),
    override val langProperties: Set<String> = emptySet()
) : EntitiesQuery(
    q,
    scopeQ,
    paginationQuery,
    attrs,
    pick,
    omit,
    datasetId,
    geoQuery,
    linkedEntityQuery,
    local,
    ordering,
    contexts,
    jsonKeys,
    expandValues,
    langProperties
)

data class EntitiesQueryFromPost(
    val entitySelectors: List<EntitySelector>? = null,
    override val q: QNode? = null,
    override val scopeQ: String? = null,
    override val paginationQuery: PaginationQuery,
    override val attrs: Set<ExpandedTerm> = emptySet(),
    override val pick: List<AttributeProjection> = emptyList(),
    override val omit: List<AttributeProjection> = emptyList(),
    override val datasetId: Set<String> = emptySet(),
    override val geoQuery: GeoQuery? = null,
    override val linkedEntityQuery: LinkedEntityQuery? = null,
    override val local: Boolean = false,
    override val ordering: OrderingParams = OrderingParams(),
    override val contexts: List<String>,
    override val jsonKeys: Set<String> = emptySet(),
    override val expandValues: Set<String> = emptySet(),
    override val langProperties: Set<String> = emptySet()
) : EntitiesQuery(
    q,
    scopeQ,
    paginationQuery,
    attrs,
    pick,
    omit,
    datasetId,
    geoQuery,
    linkedEntityQuery,
    local,
    ordering,
    contexts,
    jsonKeys,
    expandValues,
    langProperties
)
