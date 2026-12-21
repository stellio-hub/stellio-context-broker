package com.egm.stellio.search.common.tenant

import com.egm.stellio.search.support.WithKafkaContainer
import com.egm.stellio.search.support.WithTimescaleContainer
import com.egm.stellio.shared.config.supportsTransactionTimeout
import io.r2dbc.spi.ConnectionFactoryOptions
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.r2dbc.autoconfigure.R2dbcProperties
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.ActiveProfiles
import java.time.Duration

@SpringBootTest
@ActiveProfiles("test")
class DatabaseVersionCheckTests : WithTimescaleContainer, WithKafkaContainer() {

    @Autowired
    private lateinit var databaseClient: DatabaseClient

    @Autowired
    private lateinit var r2dbcProperties: R2dbcProperties

    @Test
    fun `supportsTransactionTimeout should not keep connections open when using a connection pool`() {
        val pooledUrl = r2dbcProperties.url!!.replaceFirst("r2dbc:postgresql:", "r2dbc:pool:postgresql:") +
            "?applicationName=$VERSION_CHECK_APPLICATION_NAME"
        val options = ConnectionFactoryOptions.builder()
            .from(ConnectionFactoryOptions.parse(pooledUrl))
            .option(ConnectionFactoryOptions.USER, r2dbcProperties.username as String)
            .option(ConnectionFactoryOptions.PASSWORD, r2dbcProperties.password as String)
            .build()

        options.supportsTransactionTimeout(Duration.ofSeconds(10))

        assertThat(awaitNoVersionCheckConnection()).isZero()
    }

    // the server may take a few milliseconds to terminate the backends of closed connections
    private fun awaitNoVersionCheckConnection(): Long {
        repeat(MAX_POLLS) {
            if (countVersionCheckConnections() == 0L) return 0L
            Thread.sleep(POLL_INTERVAL_MS)
        }
        return countVersionCheckConnections()
    }

    private fun countVersionCheckConnections(): Long =
        databaseClient.sql("SELECT count(*) FROM pg_stat_activity WHERE application_name = :name")
            .bind("name", VERSION_CHECK_APPLICATION_NAME)
            .map { row -> row.get(0, Number::class.java)?.toLong() ?: 0L }
            .one()
            .block() ?: 0L

    companion object {
        private const val VERSION_CHECK_APPLICATION_NAME = "stellio-version-check-test"
        private const val MAX_POLLS = 20
        private const val POLL_INTERVAL_MS = 100L
    }
}
