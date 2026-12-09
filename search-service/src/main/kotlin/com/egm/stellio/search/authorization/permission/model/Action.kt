package com.egm.stellio.search.authorization.permission.model

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.left
import arrow.core.right
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.NgsiLdAttribute
import com.egm.stellio.shared.model.NgsiLdEntity
import com.egm.stellio.shared.model.NgsiLdPropertyInstance
import com.egm.stellio.shared.util.AuthContextModel
import com.egm.stellio.shared.util.ErrorMessages.BatchOperation.PAYLOAD_MUST_BE_PROPERTY_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.BatchOperation.PAYLOAD_SINGLE_INSTANCE_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Permission.GLOBAL_POLICY_RESTRICTION_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Permission.invalidActionMessage
import com.egm.stellio.shared.util.toSqlArray
import com.fasterxml.jackson.annotation.JsonProperty

enum class Action(val value: String, private val impliedBy: Set<Action> = emptySet()) {
    @JsonProperty("own")
    OWN("own"),

    @JsonProperty("admin")
    ADMIN("admin", setOf(OWN)),

    @JsonProperty("write")
    WRITE("write", setOf(ADMIN, OWN)),

    @JsonProperty("read")
    READ("read", setOf(WRITE, ADMIN, OWN)),

    @JsonProperty("create")
    CREATE("create", setOf(WRITE, ADMIN, OWN)),

    @JsonProperty("update")
    UPDATE("update", setOf(WRITE, ADMIN, OWN)),

    @JsonProperty("delete")
    DELETE("delete", setOf(ADMIN, OWN)),

    @JsonProperty("manage-permission")
    MANAGE_PERMISSION("manage-permission", setOf(ADMIN, OWN));

    fun includedIn(): Set<Action> = impliedBy + this

    fun includedInSql(): String = includedIn().map { it.value }.toSqlArray()

    companion object {
        fun fromString(action: String): Either<APIException, Action> =
            Action.entries.find { it.value == action }?.right()
                ?: BadRequestDataException(invalidActionMessage(action)).left()
    }
}

fun NgsiLdEntity.getSpecificAccessPolicy(): Either<APIException, Action>? =
    this.properties.find { it.name == AuthContextModel.AUTH_PROP_SAP }?.getSpecificAccessPolicy()

fun NgsiLdAttribute.getSpecificAccessPolicy(): Either<APIException, Action> {
    val ngsiLdAttributeInstances = this.getAttributeInstances()
    if (ngsiLdAttributeInstances.size > 1)
        return BadRequestDataException(PAYLOAD_SINGLE_INSTANCE_MESSAGE).left()
    val ngsiLdAttributeInstance = ngsiLdAttributeInstances[0]
    if (ngsiLdAttributeInstance !is NgsiLdPropertyInstance)
        return BadRequestDataException(PAYLOAD_MUST_BE_PROPERTY_MESSAGE).left()

    val value = ngsiLdAttributeInstance.value.toString()
    return when (value) {
        "AUTH_READ" -> Action.READ.right()
        "AUTH_WRITE" -> Action.WRITE.right()
        else -> Action.fromString(value).flatMap { action ->
            if (action in setOf(Action.READ, Action.WRITE, Action.UPDATE)) action.right()
            else BadRequestDataException(GLOBAL_POLICY_RESTRICTION_MESSAGE).left()
        }
    }
}
