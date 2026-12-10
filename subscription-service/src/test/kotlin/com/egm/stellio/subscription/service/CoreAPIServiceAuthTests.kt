package com.egm.stellio.subscription.service

import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.support.WIREMOCK_URL
import com.egm.stellio.shared.support.wireMockExtension
import com.egm.stellio.shared.util.APIC_HEADER_LINK
import com.egm.stellio.shared.util.NGSILD_TENANT_HEADER
import com.egm.stellio.shared.util.shouldFail
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.subscription.config.SubscriptionProperties
import com.egm.stellio.subscription.config.WebClientConfig
import com.github.tomakehurst.wiremock.client.BasicCredentials
import com.github.tomakehurst.wiremock.client.WireMock.aResponse
import com.github.tomakehurst.wiremock.client.WireMock.containing
import com.github.tomakehurst.wiremock.client.WireMock.equalTo
import com.github.tomakehurst.wiremock.client.WireMock.get
import com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.okJson
import com.github.tomakehurst.wiremock.client.WireMock.post
import com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.reset
import com.github.tomakehurst.wiremock.client.WireMock.stubFor
import com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo
import com.github.tomakehurst.wiremock.client.WireMock.verify
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.http.HttpHeaders.AUTHORIZATION
import org.springframework.http.HttpHeaders.LINK
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, classes = [CoreAPIService::class])
@EnableConfigurationProperties(ApplicationProperties::class, SubscriptionProperties::class)
@Import(WebClientConfig::class)
@ActiveProfiles("test")
class CoreAPIServiceAuthTests {

    @Autowired
    private lateinit var coreApiService: CoreAPIService

    @BeforeEach
    fun setup() {
        reset()
    }

    @Test
    fun `getEntities should attach bearer token for tenant when calling entity service`() {
        // stub token endpoint for tenant 01
        stubFor(
            post(urlEqualTo("/realms/default/protocol/openid-connect/token"))
                .willReturn(
                    aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("""{"access_token":"access-token-01","token_type":"Bearer","expires_in":300}""")
                )
        )
        // stub entity service endpoint
        stubFor(
            get(urlEqualTo("/ngsi-ld/v1/entities?type=BeeHive"))
                .willReturn(
                    okJson("[]")
                )
        )

        runBlocking {
            val result = coreApiService.getEntities(
                tenantName = "urn:ngsi-ld:tenant:default",
                paramRequest = "?type=BeeHive",
                contextLink = APIC_HEADER_LINK
            ).shouldSucceedAndResult()
            assertEquals(0, result.size)
        }

        // verify both token call and entity call with proper headers
        verify(
            postRequestedFor(urlEqualTo("/realms/default/protocol/openid-connect/token"))
                .withRequestBody(containing("grant_type=client_credentials"))
                .withBasicAuth(BasicCredentials("stellio-subscription", "changeit"))
        )
        verify(
            getRequestedFor(urlEqualTo("/ngsi-ld/v1/entities?type=BeeHive"))
                .withHeader(LINK, equalTo(APIC_HEADER_LINK))
                .withHeader(NGSILD_TENANT_HEADER, equalTo("urn:ngsi-ld:tenant:default"))
                .withHeader(AUTHORIZATION, equalTo("Bearer access-token-01"))
        )
    }

    @Test
    fun `getEntities should raise an error when tenant is unknown`() {
        // stub entity service endpoint (but no token endpoint for unknown tenant)
        stubFor(
            get(urlEqualTo("/ngsi-ld/v1/entities?type=BeeHive"))
                .willReturn(
                    okJson("[]")
                )
        )

        runBlocking {
            coreApiService.getEntities(
                tenantName = "urn:ngsi-ld:tenant:unknown",
                paramRequest = "?type=BeeHive",
                contextLink = APIC_HEADER_LINK
            ).shouldFail {
                assertTrue(
                    it.message.contains("Could not find ClientRegistration with id 'urn:ngsi-ld:tenant:unknown'")
                )
            }
        }
    }

    companion object {
        @JvmField
        @RegisterExtension
        val wireMock = wireMockExtension()

        @JvmStatic
        @DynamicPropertySource
        fun wireMockProperties(registry: DynamicPropertyRegistry) {
            registry.add("subscription.entity-service-url") { WIREMOCK_URL }
            // declare a tenant with issuer and per-tenant client credentials mapped to wiremock
            // need to re-declare all the properties for the tenant (can't override only issuer)
            registry.add("application.tenants[0].name") { "urn:ngsi-ld:tenant:default" }
            registry.add("application.tenants[0].issuer") { "$WIREMOCK_URL/realms/default" }
            registry.add("application.tenants[0].dbSchema") { "default" }
            registry.add("application.tenants[0].clientId") { "stellio-subscription" }
            registry.add("application.tenants[0].clientSecret") { "changeit" }
        }
    }
}
