package com.egm.stellio.shared.support

import com.egm.stellio.shared.util.JSON_LD_CONTENT_TYPE
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock
import com.github.tomakehurst.wiremock.client.WireMock.get
import com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.ok
import com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo
import com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.options
import org.junit.jupiter.api.extension.AfterAllCallback
import org.junit.jupiter.api.extension.BeforeAllCallback
import org.junit.jupiter.api.extension.ExtensionContext
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Proxy
import java.net.ProxySelector
import java.net.SocketAddress
import java.net.URI
import java.util.concurrent.ConcurrentHashMap

// host in the URLs of the contexts used in the tests, routed to the context server by ContextServerProxySelector
const val CONTEXTS_HOST = "stellio.test"

class JsonLdContextServerExtension(
    val host: String = CONTEXTS_HOST
) : BeforeAllCallback, AfterAllCallback {

    private val logger = LoggerFactory.getLogger(javaClass)

    private lateinit var wireMockServer: WireMockServer

    init {
        // must be installed before the HTTP client used by the JSON-LD loader is created (it captures it)
        ContextServerProxySelector.install()
    }

    override fun beforeAll(context: ExtensionContext) {
        wireMockServer = WireMockServer(
            options()
                .dynamicPort()
                .usingFilesUnderClasspath("wiremock")
                .globalTemplating(true)
        )
        wireMockServer.start()
        WireMock.configureFor("localhost", wireMockServer.port())
        wireMockServer.stubFor(
            get(urlPathMatching("/jsonld-contexts/.*"))
                .willReturn(
                    ok()
                        .withHeader("Content-Type", JSON_LD_CONTENT_TYPE)
                        .withBodyFile("jsonld-contexts/{{request.pathSegments.[1]}}")
                )
        )
        ContextServerProxySelector.route(host, wireMockServer.port())

        logger.debug("JSON-LD context server for {} is started on port {}", host, wireMockServer.port())
    }

    override fun afterAll(context: ExtensionContext) {
        ContextServerProxySelector.unroute(host)
        wireMockServer.stop()
    }

    fun stubContext(contextName: String, contextContent: String) {
        wireMockServer.stubFor(
            get(urlPathEqualTo("/jsonld-contexts/$contextName"))
                .atPriority(1)
                .willReturn(
                    ok()
                        .withHeader("Content-Type", JSON_LD_CONTENT_TYPE)
                        .withBody(contextContent)
                )
        )
    }

    fun resetAllRequests() {
        wireMockServer.resetRequests()
    }

    fun checkGetOnUrlPath(urlPath: String) {
        wireMockServer.verify(1, getRequestedFor(urlPathEqualTo(urlPath)))
    }
}

/**
 * Routes the HTTP requests made to the hosts of the URLs of the contexts to the context servers, which listen on free
 * ports, by declaring them as HTTP proxies for these URLs. Other requests keep the default proxy selection.
 */
private object ContextServerProxySelector : ProxySelector() {

    private val defaultSelector: ProxySelector? = getDefault()
    private val routes = ConcurrentHashMap<String, Int>()

    fun install() {
        if (getDefault() !== this) setDefault(this)
    }

    fun route(host: String, serverPort: Int) {
        routes[host] = serverPort
    }

    fun unroute(host: String) {
        routes.remove(host)
    }

    override fun select(uri: URI): List<Proxy> {
        val serverPort = routes[uri.host]
        return if (serverPort != null && uri.scheme == "http")
            listOf(Proxy(Proxy.Type.HTTP, InetSocketAddress("localhost", serverPort)))
        else
            defaultSelector?.select(uri) ?: listOf(Proxy.NO_PROXY)
    }

    override fun connectFailed(uri: URI, sa: SocketAddress, ioe: IOException) {
        defaultSelector?.connectFailed(uri, sa, ioe)
    }
}
