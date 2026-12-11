package com.egm.stellio.search.common.tenant

import arrow.core.Either
import arrow.core.right
import com.egm.stellio.search.support.WithKafkaContainer
import com.egm.stellio.search.support.WithTimescaleContainer
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.GatewayTimeoutException
import com.egm.stellio.shared.model.InternalErrorException
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.test.context.ActiveProfiles
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

@SpringBootTest(properties = ["application.transaction-timeout=100ms"])
@ActiveProfiles("test")
@Import(DatabaseTransactionTimeoutTests.TimeoutTestConfiguration::class)
class DatabaseTransactionTimeoutTests : WithTimescaleContainer, WithKafkaContainer() {

    companion object {
        private const val POSTGRES_17_VERSION_NUM = 170000
    }

    @Autowired
    private lateinit var databaseTimeoutTestService: DatabaseTimeoutTestService

    @Autowired
    private lateinit var databaseClient: DatabaseClient

    // transaction_timeout only exists since PostgreSQL 17, it is disabled when running against older versions
    @BeforeEach
    fun checkTransactionTimeoutIsSupported() = runTest {
        val serverVersionNum = databaseClient.sql("SHOW server_version_num")
            .map { row -> row.get(0, String::class.java)?.toIntOrNull() ?: 0 }
            .one()
            .awaitSingleOrNull() ?: 0
        assumeTrue(serverVersionNum >= POSTGRES_17_VERSION_NUM)
    }

    @Test
    fun `runSlowQuery should return a gateway timeout when the transaction times out`() = runTest {
        val result = databaseTimeoutTestService.runSlowQuery()

        assertThat(result.leftOrNull()).isInstanceOf(GatewayTimeoutException::class.java)
    }

    @Test
    fun `runSlowStatements should time out when statements together exceed the transaction timeout`() = runTest {
        val result = databaseTimeoutTestService.runSlowStatements()

        assertThat(result.leftOrNull()).isInstanceOf(GatewayTimeoutException::class.java)
    }

    @Test
    fun `a query should succeed after a previous transaction timed out`() = runTest {
        databaseTimeoutTestService.runSlowQuery()

        val result = databaseClient.sql("SELECT 1 AS one").fetch().one().awaitSingleOrNull()

        assertThat(result).containsEntry("one", 1)
    }

    @Test
    fun `createDuplicateEntity should roll back first entity creation when the second insert fails`() = runTest {
        val entityId = "urn:ngsi-ld:Entity:${UUID.randomUUID()}"

        val result = databaseTimeoutTestService.createDuplicateEntity(entityId)
        val storedEntity = databaseClient.sql("SELECT entity_id FROM entity_payload WHERE entity_id = :entityId")
            .bind("entityId", entityId)
            .fetch()
            .one()
            .awaitSingleOrNull()

        assertThat(result.leftOrNull()).isInstanceOf(InternalErrorException::class.java)
        assertThat(storedEntity).isNull()
    }

    @TestConfiguration(proxyBeanMethods = false)
    class TimeoutTestConfiguration {

        @Bean
        fun databaseTimeoutTestService(databaseClient: DatabaseClient) =
            DatabaseTimeoutTestService(databaseClient)
    }
}

open class DatabaseTimeoutTestService(
    private val databaseClient: DatabaseClient
) {

    @Transactional
    open suspend fun runSlowQuery(): Either<APIException, Unit> {
        databaseClient.sql("SELECT pg_sleep(1)")
            .then()
            .awaitSingleOrNull()
        return Unit.right()
    }

    @Transactional
    open suspend fun runSlowStatements(): Either<APIException, Unit> {
        repeat(3) {
            databaseClient.sql("SELECT pg_sleep(0.06)")
                .then()
                .awaitSingleOrNull()
        }
        return Unit.right()
    }

    @Transactional
    open suspend fun createDuplicateEntity(entityId: String): Either<APIException, Unit> {
        repeat(2) {
            databaseClient.sql(
                "INSERT INTO entity_payload (entity_id, modified_at) VALUES (:entityId, CURRENT_TIMESTAMP)"
            )
                .bind("entityId", entityId)
                .then()
                .awaitSingleOrNull()
        }
        return Unit.right()
    }
}
