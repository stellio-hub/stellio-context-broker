package com.egm.stellio.shared.config

import io.r2dbc.spi.ConnectionFactoryOptions
import io.r2dbc.spi.Option
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.time.Duration

class ConnectionFactoryOptionsExtensionsTests {

    private val driverOptions = Option.valueOf<Map<String, String>>("options")

    @Test
    fun `withTransactionTimeout should configure a positive timeout in milliseconds`() {
        val options = ConnectionFactoryOptions.builder()
            .withTransactionTimeout(Duration.ofMillis(1500), driverOptions, isSupportedByDatabase = true)
            .build()

        assertThat(options.getValue(driverOptions))
            .isEqualTo(mapOf("transaction_timeout" to "1500ms"))
    }

    @Test
    fun `withTransactionTimeout should not configure a non-positive timeout`() {
        val options = ConnectionFactoryOptions.builder()
            .withTransactionTimeout(Duration.ZERO, driverOptions, isSupportedByDatabase = true)
            .build()

        assertThat(options.hasOption(driverOptions)).isFalse()
    }

    @Test
    fun `withTransactionTimeout should not configure a timeout not supported by the database`() {
        val options = ConnectionFactoryOptions.builder()
            .withTransactionTimeout(Duration.ofMillis(1500), driverOptions, isSupportedByDatabase = false)
            .build()

        assertThat(options.hasOption(driverOptions)).isFalse()
    }

    @Test
    fun `supportsTransactionTimeout should return false without checking the database for a non-positive timeout`() {
        val options = ConnectionFactoryOptions.builder()
            .option(ConnectionFactoryOptions.DRIVER, "unknown")
            .build()

        assertThat(options.supportsTransactionTimeout(Duration.ZERO)).isFalse()
    }

    @Test
    fun `supportsTransactionTimeout should return true if the database version cannot be checked`() {
        val options = ConnectionFactoryOptions.builder()
            .option(ConnectionFactoryOptions.DRIVER, "unknown")
            .build()

        assertThat(options.supportsTransactionTimeout(Duration.ofSeconds(50))).isTrue()
    }

    @ParameterizedTest
    @CsvSource(
        "16.4, 16",
        "17.0, 17",
        "18.1 (Debian 18.1-1.pgdg120+1), 18",
        "19beta1, 19"
    )
    fun `parsePostgresMajorVersion should extract the major version`(serverVersion: String, expected: Int) {
        assertThat(parsePostgresMajorVersion(serverVersion)).isEqualTo(expected)
    }

    @Test
    fun `parsePostgresMajorVersion should return null for an unexpected version format`() {
        assertThat(parsePostgresMajorVersion("unknown")).isNull()
    }
}
