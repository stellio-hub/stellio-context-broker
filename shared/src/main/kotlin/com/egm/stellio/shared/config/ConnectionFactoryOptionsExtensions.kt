package com.egm.stellio.shared.config

import com.egm.stellio.shared.util.ErrorMessages.Database.DATABASE_VERSION_CHECK_FAILURE_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Database.transactionTimeoutNotSupportedMessage
import io.r2dbc.spi.Closeable
import io.r2dbc.spi.ConnectionFactories
import io.r2dbc.spi.ConnectionFactoryOptions
import io.r2dbc.spi.Option
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import java.time.Duration

private const val TRANSACTION_TIMEOUT_OPTION = "transaction_timeout"
private const val TRANSACTION_TIMEOUT_MIN_POSTGRES_VERSION = 17
private const val DATABASE_VERSION_CHECK_TIMEOUT = 30L

private val logger = LoggerFactory.getLogger("com.egm.stellio.shared.config.ConnectionFactoryOptionsExtensions")

// PostgreSQL 17+ applies this timeout to the whole transaction, including implicit single-statement transactions.
fun ConnectionFactoryOptions.Builder.withTransactionTimeout(
    transactionTimeout: Duration,
    driverOptions: Option<Map<String, String>>,
    isSupportedByDatabase: Boolean
): ConnectionFactoryOptions.Builder =
    if (isSupportedByDatabase && transactionTimeout.isPositive)
        option(
            driverOptions,
            mapOf(TRANSACTION_TIMEOUT_OPTION to "${transactionTimeout.toMillis()}ms")
        )
    else this

// PostgreSQL < 17 refuses connections setting transaction_timeout, so the server version is checked once at startup.
// If the version cannot be read, the timeout is kept, so the connection error surfaces as before.
fun ConnectionFactoryOptions.supportsTransactionTimeout(transactionTimeout: Duration): Boolean {
    if (!transactionTimeout.isPositive) return false

    val serverVersion = runCatching { fetchServerVersion() }
        .onFailure { logger.warn(DATABASE_VERSION_CHECK_FAILURE_MESSAGE, it) }
        .getOrNull()
        ?: return true
    val majorVersion = parsePostgresMajorVersion(serverVersion) ?: return true

    return (majorVersion >= TRANSACTION_TIMEOUT_MIN_POSTGRES_VERSION).also { supported ->
        if (!supported) logger.warn(transactionTimeoutNotSupportedMessage(serverVersion))
    }
}

// server_version is reported as "16.4" or "16.4 (Debian 16.4-1.pgdg120+1)"
internal fun parsePostgresMajorVersion(serverVersion: String): Int? =
    serverVersion.trim().takeWhile { it.isDigit() }.toIntOrNull()

// A r2dbc:pool URL gives a dedicated pool, closed once the version is read so its connections are not kept open
private fun ConnectionFactoryOptions.fetchServerVersion(): String? {
    val connectionFactory = ConnectionFactories.get(this)
    return try {
        Mono.usingWhen(
            Mono.from(connectionFactory.create()),
            { connection -> Mono.justOrEmpty(connection.metadata.databaseVersion) },
            { connection -> connection.close() }
        ).block(Duration.ofSeconds(DATABASE_VERSION_CHECK_TIMEOUT))
    } finally {
        (connectionFactory as? Closeable)?.let {
            Mono.from(it.close()).onErrorComplete().block(Duration.ofSeconds(DATABASE_VERSION_CHECK_TIMEOUT))
        }
    }
}
