package com.egm.stellio.shared.queryparameter

typealias QP = QueryParameter

enum class QueryParameter(
    val key: String,
) {
    ID("id"),
    TYPE("type"),
    ID_PATTERN("idPattern"),
    ATTRS("attrs"),
    PICK("pick"),
    OMIT("omit"),
    Q("q"),
    SCOPEQ("scopeQ"),
    GEOMETRY_PROPERTY("geometryProperty"),
    LANG("lang"),
    LANG_PROPERTIES("langProperties"),
    DATASET_ID("datasetId"),
    CONTAINED_BY("containedBy"),
    JOIN("join"),
    JOIN_LEVEL("joinLevel"),
    OPTIONS("options"),
    FORMAT("format"),
    OBSERVED_AT("observedAt"),
    ORDER_BY("orderBy"),

    // geoQuery
    GEOREL("georel"),
    GEOMETRY("geometry"),
    COORDINATES("coordinates"),
    GEOPROPERTY("geoproperty"),

    // purge entities
    KEEP("keep"),
    DROP("drop"),

    // temporal
    TIMEREL("timerel"),
    TIMEAT("timeAt"),
    ENDTIMEAT("endTimeAt"),
    AGGRPERIODDURATION("aggrPeriodDuration"),
    AGGRMETHODS("aggrMethods"),
    LASTN("lastN"),
    FIRSTN("firstN"),
    OFFSETN("offsetN"),
    TIMEPROPERTY("timeproperty"),

    // authz
    ACTION("action"),
    ASSIGNEE("assignee"),
    ASSIGNER("assigner"),
    TARGET_ID("targetId"),
    TARGET_TYPE("targetType"),
    TARGET_SCOPEQ("targetScopeQ"),
    DETAILS_PICK("detailsPick"),

    // service executions
    SERVICE_ID("serviceId"),
    ENTITY_ID("entityId"),
    EXECUTION_STATUS("executionStatus"),

    // pagination
    COUNT("count"),
    OFFSET("offset"),
    LIMIT("limit"),

    DELETE_ALL("deleteAll"),

    // jsonldContexts
    RELOAD("reload"),

    // not implemented yet
    EXPAND_VALUES("expandValues"),
    CSF("csf"),
    ENTITY_MAP("entityMap"),
    DETAILS("details"),
    COLLATION("collation"),
    ORDER_FROM("orderFrom"),
    ORDER_GEOMETRY("orderGeometry"),
    JSON_KEYS("jsonKeys"),

    // TS 104 176 §6.4.11 limiting distributed operations
    LOCAL("local"),
    VIA("Via");

    override fun toString(): String {
        return key
    }
}
