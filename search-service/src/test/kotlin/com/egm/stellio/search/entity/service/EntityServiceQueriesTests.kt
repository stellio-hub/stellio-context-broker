package com.egm.stellio.search.entity.service

import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.common.model.OrderingParams
import com.egm.stellio.search.entity.model.Attribute
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.model.EntitiesQueryFromPost
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.search.support.WithKafkaContainer
import com.egm.stellio.search.support.WithTimescaleContainer
import com.egm.stellio.search.temporal.service.AttributeInstanceService
import com.egm.stellio.shared.model.ENTITY_TYPE_WILDCARD
import com.egm.stellio.shared.model.EntitySelector
import com.egm.stellio.shared.queryparameter.GeoQuery
import com.egm.stellio.shared.queryparameter.PaginationQuery
import com.egm.stellio.shared.queryparameter.parseQQuery
import com.egm.stellio.shared.util.APIARY_IRI
import com.egm.stellio.shared.util.APIC_COMPOUND_CONTEXTS
import com.egm.stellio.shared.util.BEEHIVE_IRI
import com.egm.stellio.shared.util.BEEKEEPER_IRI
import com.egm.stellio.shared.util.DEVICE_IRI
import com.egm.stellio.shared.util.NAME_IRI
import com.egm.stellio.shared.util.SENSOR_IRI
import com.egm.stellio.shared.util.geoJsonToWkt
import com.egm.stellio.shared.util.loadSampleData
import com.egm.stellio.shared.util.sampleDataToNgsiLdEntity
import com.egm.stellio.shared.util.shouldSucceed
import com.egm.stellio.shared.util.shouldSucceedAndResult
import com.egm.stellio.shared.util.shouldSucceedWith
import com.egm.stellio.shared.util.toListOfString
import com.egm.stellio.shared.util.toUri
import com.ninjasquad.springmockk.MockkBean
import io.mockk.coEvery
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate
import org.springframework.data.r2dbc.core.delete
import org.springframework.test.context.ActiveProfiles

@SpringBootTest
@ActiveProfiles("test")
class EntityServiceQueriesTests : WithTimescaleContainer, WithKafkaContainer() {

    @Autowired
    private lateinit var entityQueryService: EntityQueryService

    @Autowired
    private lateinit var entityService: EntityService

    @MockkBean
    private lateinit var authorizationService: AuthorizationService

    @MockkBean(relaxed = true)
    private lateinit var attributeInstanceService: AttributeInstanceService

    @Autowired
    private lateinit var r2dbcEntityTemplate: R2dbcEntityTemplate

    val entity01Uri = "urn:ngsi-ld:BeeHive:01".toUri()
    val entity02Uri = "urn:ngsi-ld:BeeHive:02".toUri()
    val entity04Uri = "urn:ngsi-ld:Beekeeper:04".toUri()
    val entity05Uri = "urn:ngsi-ld:Apiary:05".toUri()

    @BeforeAll
    fun createEntities() {
        val firstRawEntity = loadSampleData("entity_with_all_attributes_1.jsonld")
        val secondRawEntity = loadSampleData("entity_with_all_attributes_2.jsonld")
        val thirdRawEntity = loadSampleData("entity_with_multi_types.jsonld")
        val fourthRawEntity = loadSampleData("beekeeper.jsonld")
        val fifthRawEntity = loadSampleData("apiary.jsonld")

        coEvery { authorizationService.userCanCreateEntities() } returns Unit.right()
        coEvery { attributeInstanceService.create(any()) } returns Unit.right()
        coEvery { authorizationService.createEntityOwnerRight(any()) } returns Unit.right()
        coEvery { authorizationService.createScopesOwnerRights(any()) } returns Unit.right()

        runBlocking {
            listOf(firstRawEntity, secondRawEntity, thirdRawEntity, fourthRawEntity, fifthRawEntity).forEach {
                val (expandedEntity, ngsiLdEntity) = it.sampleDataToNgsiLdEntity().shouldSucceedAndResult()
                entityService.createEntity(ngsiLdEntity, expandedEntity).shouldSucceed()
            }
        }
    }

    @AfterAll
    fun deleteEntities() {
        r2dbcEntityTemplate.delete<Entity>().from("entity_payload").all().block()
        r2dbcEntityTemplate.delete<Attribute>().from("temporal_entity_attribute").all().block()
    }

    @ParameterizedTest
    @CsvSource(
        "$BEEHIVE_IRI, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "'$APIARY_IRI|$BEEKEEPER_IRI', 3, 'urn:ngsi-ld:Apiary:05,urn:ngsi-ld:Beekeeper:04,urn:ngsi-ld:MultiTypes:03'",
        "'$APIARY_IRI,$BEEKEEPER_IRI', 3, 'urn:ngsi-ld:Apiary:05,urn:ngsi-ld:Beekeeper:04,urn:ngsi-ld:MultiTypes:03'",
        "$BEEKEEPER_IRI, 2, 'urn:ngsi-ld:Beekeeper:04,urn:ngsi-ld:MultiTypes:03'",
        "'$BEEKEEPER_IRI;$SENSOR_IRI', 1, urn:ngsi-ld:MultiTypes:03",
        "'$BEEKEEPER_IRI;$DEVICE_IRI', 0, ",
        "$DEVICE_IRI, 0, ",
        "$SENSOR_IRI, 1, urn:ngsi-ld:MultiTypes:03",
        "'($BEEKEEPER_IRI;$SENSOR_IRI),$DEVICE_IRI', 1, urn:ngsi-ld:MultiTypes:03"
    )
    fun `queryEntities should retrieve entities according types selection languages`(
        types: String,
        expectedCount: Int,
        expectedListOfEntities: String?
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = types,
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
        if (expectedListOfEntities != null)
            assertThat(expectedListOfEntities.split(",")).containsAll(entitiesIds.toListOfString())
    }

    @ParameterizedTest
    @CsvSource(
        "/Madrid/Gardens/ParqueNorte, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "/Madrid/+/ParqueNorte, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "/CompanyA/#, 1, urn:ngsi-ld:BeeHive:01",
        "/CompanyA/OrganizationB/UnitC/#, 1, urn:ngsi-ld:BeeHive:01",
        "/Madrid/Gardens/ParqueNorte/#, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "/Madrid/+/#, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "/Madrid/Gardens/Parque/#, 0,",
        "(/Madrid/+/ParqueNorte;/CompanyA/+/UnitC), 1, urn:ngsi-ld:BeeHive:01",
        "/#, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "(/Madrid/Gardens/ParqueNorte;/CompanyA/OrganizationB/UnitC), 1, urn:ngsi-ld:BeeHive:01",
        "'/Madrid/Gardens/ParqueNorte,/CompanyA/OrganizationB/UnitC',2,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "levelA/levelB, 1, urn:ngsi-ld:BeeHive:02",
        "levelA/#, 1, urn:ngsi-ld:BeeHive:02",
        "/levelA/levelB, 0,"
    )
    fun `queryEntities should retrieve entities according to scope query`(
        scopeQ: String,
        expectedCount: Int,
        expectedListOfEntities: String?
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    scopeQ = scopeQ,
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
        if (expectedListOfEntities != null)
            assertThat(expectedListOfEntities.split(",")).containsAll(entitiesIds.toListOfString())
    }

    @Test
    fun `queryEntities should retrieve entities according to ids and a type`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    ids = setOf(entity02Uri),
                    typeSelection = BEEHIVE_IRI,
                    paginationQuery = PaginationQuery(limit = 2, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(1, entitiesIds.size)
        assertThat(entitiesIds).contains(entity02Uri)
    }

    @Test
    fun `queryEntities should retrieve entities according to ids and a selection of types`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    ids = setOf(entity02Uri, entity05Uri),
                    typeSelection = "$APIARY_IRI|$BEEHIVE_IRI",
                    paginationQuery = PaginationQuery(limit = 2, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(2, entitiesIds.size)
        assertThat(entitiesIds).contains(entity02Uri, entity05Uri)
    }

    @Test
    fun `queryEntities should retrieve entities according to attrs and types`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    paginationQuery = PaginationQuery(limit = 2, offset = 0),
                    attrs = setOf(NAME_IRI),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(1, entitiesIds.size)
        assertThat(entitiesIds).contains(entity01Uri)
    }

    @Test
    fun `queryEntities should retrieve entities by a list of ids`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    ids = setOf(entity02Uri),
                    typeSelection = BEEHIVE_IRI,
                    paginationQuery = PaginationQuery(limit = 1, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(1, entitiesIds.size)
        assertThat(entitiesIds).contains(entity02Uri)
    }

    @Test
    fun `queryEntities should retrieve entities with respect to limit and offset`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    paginationQuery = PaginationQuery(limit = 1, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(1, entitiesIds.size)
    }

    @Test
    fun `queryEntities should retrieve entities with respect to idPattern`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    idPattern = ".*urn:ngsi-ld:BeeHive:01.*",
                    paginationQuery = PaginationQuery(limit = 1, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(1, entitiesIds.size)
        assertThat(entitiesIds).contains(entity01Uri)
    }

    @ParameterizedTest
    @CsvSource(
        "integer==213, 1, urn:ngsi-ld:BeeHive:01",
        "relationship==urn:ngsi-ld:AnotherEntity:01, 1, urn:ngsi-ld:BeeHive:01",
        "relationship==\"urn:ngsi-ld:AnotherEntity:01\", 1, urn:ngsi-ld:BeeHive:01",
        "relationship==urn:ngsi-ld:YetAnotherEntity:01, 0, ",
        "relationship==\"urn:ngsi-ld:YetAnotherEntity:01\", 0, ",
        "relationship==urn:ngsi-ld:AnotherEntity:01;name==\"name\", 1, urn:ngsi-ld:BeeHive:01",
        "relationship==urn:ngsi-ld:AnotherEntity:01;name==\"anotherName\", 0, ",
        "multiValuedRelationship==urn:ngsi-ld:AnotherEntity:01, 1, urn:ngsi-ld:BeeHive:01",
        "multiValuedRelationship==urn:ngsi-ld:AnotherEntity:05, 0, ",
        "listProperty, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "listRelationship, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "(float==21.34|float==44.75), 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "integer==213;boolean==true, 1, urn:ngsi-ld:BeeHive:01",
        "(integer>200|integer<100);observedProperty.observedAt<2023-02-25T00:00:00Z, 1, urn:ngsi-ld:BeeHive:01",
        "string~=\"(?i)another.*\", 1, urn:ngsi-ld:BeeHive:02",
        "string!~=\"(?i)another.*\";string, 1, 'urn:ngsi-ld:BeeHive:01'",
        "(string!~=\"(?i)another.*\";integer==213), 1, urn:ngsi-ld:BeeHive:01",
        "simpleQuoteString~=\"(?i).*It's a name.*\", 1, urn:ngsi-ld:BeeHive:01",
        "simpleQuoteString~=\"(?i)^it's.*\", 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "simpleQuoteString==\"It's a name\", 1, urn:ngsi-ld:BeeHive:01",
        "'parenthesisString==\"Ammotragus lervia (Pallas, 1777)\"', 1, urn:ngsi-ld:BeeHive:01",
        "dateTime==2023-02-16T00:00:00Z, 1, urn:ngsi-ld:BeeHive:01",
        "dateTime~=2023-02-16T00:00:00Z, 1, urn:ngsi-ld:BeeHive:01",
        "dateTime>2023-02-16T00:00:00Z, 1, urn:ngsi-ld:BeeHive:02",
        "boolean==true, 1, urn:ngsi-ld:BeeHive:01",
        "observedProperty.observedAt>2023-02-25T00:00:00Z, 1, urn:ngsi-ld:BeeHive:02",
        "observedProperty.observedAt>2023-02-01T00:00:00Z, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "observedProperty.observedAt<2023-01-01T00:00:00Z, 0, ",
        "name.createdAt>2023-02-01T00:00:00Z, 1, urn:ngsi-ld:BeeHive:01",
        "propertyWithMetadata.unitCode==\"MTR\", 1, urn:ngsi-ld:BeeHive:02",
        "propertyWithMetadata.license==\"GPL\", 1, urn:ngsi-ld:BeeHive:02",
        "propertyWithMetadata.license.since==\"2023\", 1, urn:ngsi-ld:BeeHive:02",
        "propertyWithMetadata.source[author]==\"EGM\", 1, urn:ngsi-ld:BeeHive:01",
        "propertyWithMetadata.source[author]==\"Dummy Company\", 0, ",
        "propertyWithMetadata.author==urn:ngsi-ld:Person:01, 1, urn:ngsi-ld:BeeHive:01",
        """'propertyWithMetadata.author==urn:ngsi-ld:Person:01,urn:ngsi-ld:Person:02', 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'""",
        "multiInstanceProperty.datasetId==urn:ngsi-ld:Dataset:01, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "multiInstanceProperty.datasetId==urn:ngsi-ld:Dataset:02, 1, urn:ngsi-ld:BeeHive:01",
        "multiInstanceProperty.datasetId==urn:ngsi-ld:Dataset:10, 0, ",
        "propertyWithMetadata.valueType, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "propertyWithMetadata.valueType==\"Text\", 1, urn:ngsi-ld:BeeHive:01",
        "propertyWithMetadata.valueType==https://uri.etsi.org/ngsi-ld/default-context/Text, 1, urn:ngsi-ld:BeeHive:01",
        """'propertyWithMetadata.valueType=="Text","Number"', 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'""",
        "propertyWithMetadata.valueType!=\"Text\", 1, urn:ngsi-ld:BeeHive:02",
        "propertyWithMetadata.valueType==\"Boolean\", 0, ",
        "listProperty.valueType==\"Text\", 1, urn:ngsi-ld:BeeHive:01",
        "jsonObject[aString]==\"flow monitoring\", 1, urn:ngsi-ld:BeeHive:02",
        "jsonObject[aNumber]==93.93, 1, urn:ngsi-ld:BeeHive:02",
        "jsonObject[aSimpleQuote]==\"precipitation's measures\", 1, urn:ngsi-ld:BeeHive:01",
        "jsonObject[anObject.name]==\"River\", 1, urn:ngsi-ld:BeeHive:02",
        "jsonObject[anObject.name]==\"Sea\", 0, ",
        "!name;integer==143, 1, urn:ngsi-ld:BeeHive:02",
        "!name;integer==213, 0, ",
        "integer==143..213, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "integer==144..213, 1, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "integer==100..120, 0, ",
        "listOfString==\"iot\", 1, urn:ngsi-ld:BeeHive:01",
        "listOfString==\"data's processing\", 1, urn:ngsi-ld:BeeHive:01",
        "listOfString==\"stellio\", 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        """'listOfString=="iot","dataviz"', 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'""",
        """'listOfString=="fiware","egm"', 0, """,
        "'listOfInt==12,14', 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "'listOfInt==12', 1, urn:ngsi-ld:BeeHive:01",
        "date, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "localizedName[en]==\"Bee Hive One\", 1, urn:ngsi-ld:BeeHive:01",
        "localizedName[en]~=\"Bee.*\", 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "localizedName[de]==\"something\", 0, ",
        "localizedUrl[en]==http://localhost/en/beehive, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "localizedUrl[en]==http://localhost/fr/ruche, 0, ",
        "propWithLangSub.langSub[en]==\"sub lang one\", 1, urn:ngsi-ld:BeeHive:01",
        "propWithLangSub.langSub[en]~=\"sub lang.*\", 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "propWithLangSub.langSub[de]==\"anything\", 0, ",
        "integer!=213, 1, urn:ngsi-ld:BeeHive:02",
        "integer!=\"abc\", 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "listOfString!=\"stellio\", 0, ",
        "listOfString!=\"iot\", 1, urn:ngsi-ld:BeeHive:02",
        """'listOfString!="iot","dataviz"', 0, """,
        """'listOfString!="fiware","egm"', 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'""",
        "listOfInt!=10..12, 1, urn:ngsi-ld:BeeHive:02",
        "listOfInt!=20..30, 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "relationship!=urn:ngsi-ld:AnotherEntity:01, 1, urn:ngsi-ld:BeeHive:02",
        "multiValuedRelationship!=urn:ngsi-ld:AnotherEntity:01, 1, urn:ngsi-ld:BeeHive:02",
        "multiInstanceProperty!=42, 1, urn:ngsi-ld:BeeHive:02",
        "jsonObject[anObject.name]!=\"River\", 1, urn:ngsi-ld:BeeHive:01",
        "jsonObject[aSimpleQuote]!=\"anything\", 1, urn:ngsi-ld:BeeHive:01",
        "propertyWithMetadata.source[author]!=\"EGM\", 0, ",
        "localizedName[fr]!=\"Ruche Une\", 0, ",
        "localizedName[fr]!=\"anything\", 1, urn:ngsi-ld:BeeHive:01",
        "localizedName[*]==\"Bee Hive One\", 1, urn:ngsi-ld:BeeHive:01",
        "localizedName[*]!=\"Bee Hive One\", 1, urn:ngsi-ld:BeeHive:02",
        "localizedName[*]!=\"anything\", 2, 'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "'a''b==1', 0, ",
        "'a''b==urn:ngsi-ld:AnotherEntity:01', 0, ",
        "'a''b==urn:ngsi-ld:AnotherEntity:01,urn:ngsi-ld:AnotherEntity:02', 0, ",
        "'a''b', 0, ",
        "'jsonObject[a''b]!=1', 0, "
    )
    fun `queryEntities should retrieve entities according to q parameter`(
        q: String,
        expectedCount: Int,
        expectedListOfEntities: String?
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    q = parseQQuery(q).shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS,
                    langProperties = setOf("localizedName", "localizedUrl", "langSub")
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
        if (expectedListOfEntities != null)
            assertThat(expectedListOfEntities.split(",")).containsAll(entitiesIds.toListOfString())
    }

    @ParameterizedTest
    @CsvSource(
        "localizedName[en]==\"Bee Hive One\", 0",
        "localizedName[*]==\"Bee Hive One\", 0",
        "localizedName[en]~=\"Bee.*\", 0",
        "localizedUrl[en]==http://localhost/en/beehive, 0",
        "localizedName==\"Bee Hive One\", 1"
    )
    fun `queryEntities should read the trailing path as JSON member names when not named in langProperties`(
        q: String,
        expectedCount: Int
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    q = parseQQuery(q).shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
    }

    @ParameterizedTest
    @CsvSource(
        "near;minDistance==1600000, Polygon, '[[[100.0, 0.0], [101.0, 0.0], [101.0, -1.0], [100.0, 0.0]]]', 0",
        "near;maxDistance==1000, Polygon, '[[[100.0, 0.0], [101.0, 0.0], [101.0, -1.0], [100.0, 0.0]]]', 1",
        "within, Polygon, '[[[90.0, 0.0], [100.0, 10.0], [110.0, 0.0], [100.0, -10.0], [90.0, 0.0]]]', 1",
        "within, Polygon, '[[[80.0, 0.0], [90.0, 5.0], [90.0, 0.0], [80.0, 0.0]]]', 0",
        "contains, Polygon, '[[[90.0, 0.0], [100.0, 10.0], [110.0, 0.0], [100.0, -10.0], [90.0, 0.0]]]', 0",
        "equals, Point, '[100.0, 0.0]', 1",
        "equals, Point, '[101.0, 0.0]', 0",
        "equals, Point, '[100.0, 0.0, 50.0]', 1",
        "within, Polygon, '[[[95.0, -5.0, 50.0], [105.0, -5.0, 50.0], [100.0, 5.0, 50.0], [95.0, -5.0, 50.0]]]', 1",
        "intersects, Polygon, '[[[100.0, 0.0], [101.0, 0.0], [101.0, 1.0], [100.0, 1.0], [100.0, 0.0]]]', 1",
        "intersects, Polygon, '[[[101.0, 0.0], [102.0, 0.0], [102.0, -1.0], [101.0, 0.0]]]', 0",
        "disjoint, Point, '[101.0, 0.0]', 2",
        "disjoint, Polygon, '[[[100.0, 0.0], [101.0, 0.0], [101.0, -1.0], [100.0, 0.0]]]', 1"
    )
    fun `queryEntities should retrieve entities according to geoquery parameter`(
        georel: String,
        geometry: String,
        coordinates: String,
        expectedCount: Int
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    paginationQuery = PaginationQuery(limit = 2, offset = 0),
                    geoQuery = GeoQuery(
                        georel = georel,
                        geometry = GeoQuery.GeometryType.forType(geometry)!!,
                        coordinates = coordinates,
                        wktCoordinates = geoJsonToWkt(
                            GeoQuery.GeometryType.forType(geometry)!!,
                            coordinates
                        ).getOrNull()!!
                    ),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
    }

    @Test
    fun `queryEntities should retrieve entities according to one entity selector`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI)
                    ),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds)
            .hasSize(2)
            .contains(entity01Uri, entity02Uri)
    }

    @Test
    fun `queryEntities should retrieve entities without type restriction when entity selector type is wildcard`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = ENTITY_TYPE_WILDCARD)
                    ),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds)
            .hasSize(5)
            .contains(
                entity01Uri,
                entity02Uri,
                "urn:ngsi-ld:MultiTypes:03".toUri(),
                entity04Uri,
                entity05Uri
            )
    }

    @Test
    fun `queryEntities should retrieve entities with a query without an entity selector`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    scopeQ = "/Madrid/Gardens/ParqueNorte",
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds)
            .hasSize(2)
            .contains(entity01Uri, entity02Uri)
    }

    @Test
    fun `queryEntities should retrieve entities according to two entity selectors with type and idPattern`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI),
                        EntitySelector(
                            id = null,
                            idPattern = "urn:ngsi-ld:Beekeeper:*",
                            typeSelection = BEEKEEPER_IRI
                        )
                    ),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds)
            .hasSize(3)
            .contains(entity01Uri, entity02Uri, entity04Uri)
    }

    @Test
    fun `queryEntities should retrieve entities according to two entity selectors with type and id`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI),
                        EntitySelector(
                            id = entity05Uri,
                            idPattern = null,
                            typeSelection = APIARY_IRI
                        )
                    ),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds)
            .hasSize(3)
            .contains(entity01Uri, entity02Uri, entity05Uri)
    }

    @Test
    fun `queryEntities should retrieve entities for two selectors with one matching nothing`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI),
                        EntitySelector(
                            id = entity05Uri,
                            idPattern = null,
                            typeSelection = BEEKEEPER_IRI
                        )
                    ),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds)
            .hasSize(2)
            .contains(entity01Uri, entity02Uri)
    }

    @Test
    fun `queryEntities should apply the received access right filter`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                "" to "(entity_payload.entity_id IN ('urn:ngsi-ld:BeeHive:02'))"
            )

        assertEquals(1, entitiesIds.size)
        assertThat(entitiesIds).contains(entity02Uri)
    }

    @ParameterizedTest
    @CsvSource(
        "id;asc,'urn:ngsi-ld:Apiary:05,urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:Beekeeper:04,urn:ngsi-ld:MultiTypes:03'",
        "id;desc,'urn:ngsi-ld:MultiTypes:03,urn:ngsi-ld:Beekeeper:04,urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:Apiary:05'",
        "createdAt,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:MultiTypes:03,urn:ngsi-ld:Beekeeper:04,urn:ngsi-ld:Apiary:05'",
        "name;desc,'urn:ngsi-ld:BeeHive:01'",
        "string,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "relationship,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "multiValuedRelationship,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "string.createdAt,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "integer;desc,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "float;desc,'urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:BeeHive:01'",
        "observedProperty.observedAt,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "jsonObject[aNumber];desc,'urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:BeeHive:01'",
        "jsonObject[aString];desc,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "jsonObject[anObject.name];desc,'urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:BeeHive:01'",
        "jsonObject[anObject.name];asc,'urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:BeeHive:02'",
        "propertyWithMetadata.license;desc,'urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:BeeHive:01'",
        "'type,id;desc','urn:ngsi-ld:Apiary:05,urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:BeeHive:01,urn:ngsi-ld:Beekeeper:04,urn:ngsi-ld:MultiTypes:03'",
        "'relationship;desc,name','urn:ngsi-ld:BeeHive:02,urn:ngsi-ld:BeeHive:01'",
    )
    fun `queryEntities should apply order by`(orderBy: String, expectedOrderString: String) = runTest {
        val expectedOrder = expectedOrderString.split(",").map { it.toUri() }
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    ordering = OrderingParams.fromUnparsedOrderBy(
                        orderBy.split(','),
                        APIC_COMPOUND_CONTEXTS
                    ).getOrNull()!!,
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        expectedOrder.forEachIndexed { index, expectedId ->
            assertEquals(expectedId, entitiesIds[index])
        }
    }

    @Test
    fun `queryEntitiesCount should retrieve the count of entities`() = runTest {
        entityQueryService.queryEntitiesCount(
            EntitiesQueryFromGet(
                typeSelection = BEEHIVE_IRI,
                paginationQuery = PaginationQuery(limit = 30, offset = 0),
                contexts = APIC_COMPOUND_CONTEXTS
            ),
            null
        ).shouldSucceedWith { assertEquals(2, it) }
    }

    @Test
    fun `queryEntitiesCount should retrieve the count of entities according to access rights`() = runTest {
        entityQueryService.queryEntitiesCount(
            EntitiesQueryFromGet(
                ids = setOf(entity02Uri, entity01Uri),
                typeSelection = BEEHIVE_IRI,
                paginationQuery = PaginationQuery(limit = 30, offset = 0),
                contexts = APIC_COMPOUND_CONTEXTS
            ),
            "" to "entity_payload.entity_id IN ('urn:ngsi-ld:BeeHive:01')"
        )
            .shouldSucceedWith { assertEquals(1, it) }
    }

    @Test
    fun `queryEntities should return an empty list if no entity matches the requested type`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    ids = setOf(entity02Uri, entity01Uri),
                    typeSelection = "https://ontology.eglobalmark.com/apic#UnknownType",
                    paginationQuery = PaginationQuery(limit = 2, offset = 10),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds).isEmpty()
    }

    @Test
    fun `queryEntities should return an empty list if no entity matches the requested attributes`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    paginationQuery = PaginationQuery(limit = 2, offset = 10),
                    attrs = setOf("unknownAttribute"),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertThat(entitiesIds).isEmpty()
    }

    @ParameterizedTest
    @CsvSource(
        "jsonProp[aString]==\"flow monitoring\", jsonProp, 1, urn:ngsi-ld:BeeHive:02",
        "jsonProp[aNumber]==93.93, jsonProp, 1, urn:ngsi-ld:BeeHive:02",
        "jsonProp[aNumber]>90, jsonProp, 1, urn:ngsi-ld:BeeHive:02",
        "jsonProp[aNumber]==12..14, jsonProp, 1, urn:ngsi-ld:BeeHive:01",
        "jsonProp[aNumber]!=12..14, jsonProp, 1, urn:ngsi-ld:BeeHive:02",
        "jsonProp[unknownKey]!=12, jsonProp, 0, ",
        "'jsonProp[a''b]==12', jsonProp, 0, ",
        "jsonProp[anObject.name]==\"City\", jsonProp, 1, urn:ngsi-ld:BeeHive:01",
        "jsonProp[anObject.name]==\"Sea\", jsonProp, 0, ",
        "jsonProp==\"flow monitoring\", jsonProp, 0, ",
        "propWithJsonSub.jsonSub[sensor]==\"S01\", propWithJsonSub, 1, urn:ngsi-ld:BeeHive:01",
        "propWithJsonSub.jsonSub[reading]==7.3, propWithJsonSub, 1, urn:ngsi-ld:BeeHive:01",
        "propWithJsonSub.jsonSub[reading]==3..8, propWithJsonSub, 2, "
    )
    fun `queryEntities should retrieve entities with q on a JsonProperty attribute and sub-attribute`(
        q: String,
        jsonKeys: String,
        expectedCount: Int,
        expectedListOfEntities: String?
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    q = parseQQuery(q).shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS,
                    jsonKeys = setOf(jsonKeys)
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
        if (expectedListOfEntities != null)
            assertThat(expectedListOfEntities.split(",")).containsAll(entitiesIds.toListOfString())
    }

    @ParameterizedTest
    @CsvSource(
        "category==\"BeeHive\", category, 1, urn:ngsi-ld:BeeHive:01",
        "category==\"Apiary\", category, 0, ",
        "propWithVocabSub.vocabSub==\"BeeHive\", propWithVocabSub, 1, urn:ngsi-ld:BeeHive:01",
        "propWithVocabSub.vocabSub==\"Apiary\", propWithVocabSub, 1, urn:ngsi-ld:BeeHive:02",
        "propWithVocabSub.vocabSub==\"Beekeeper\", propWithVocabSub, 0, ",
        "category!=\"BeeHive\", category, 0, ",
        "category!=\"Apiary\", category, 1, urn:ngsi-ld:BeeHive:01",
        "'category==BeeHive,Apiary', category, 1, urn:ngsi-ld:BeeHive:01",
        """'category=="BeeHive","Apiary"', category, 1, urn:ngsi-ld:BeeHive:01""",
        """'category!="BeeHive","Apiary"', category, 0, """,
        """'category!="Beekeeper","Apiary"', category, 1, urn:ngsi-ld:BeeHive:01""",
        """'category=="Bee''s","Apiary"', category, 0, """,
    )
    fun `queryEntities should retrieve entities with q on a VocabProperty attribute and sub-attribute`(
        q: String,
        expandValues: String,
        expectedCount: Int,
        expectedListOfEntities: String?
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    q = parseQQuery(q).shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS,
                    expandValues = setOf(expandValues)
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
        if (expectedListOfEntities != null)
            assertThat(expectedListOfEntities.split(",")).containsAll(entitiesIds.toListOfString())
    }

    @Test
    fun `queryEntities should not match entities when expandValues is not set for a vocab attribute`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    q = parseQQuery("category==\"BeeHive\"").shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        // Without expandValues, "BeeHive" is treated as a plain string, not matched against the stored IRI
        assertThat(entitiesIds).isEmpty()
    }

    @ParameterizedTest
    @CsvSource(
        "integer==213, 1, urn:ngsi-ld:BeeHive:01",
        "integer==143, 1, urn:ngsi-ld:BeeHive:02",
        "boolean==true, 1, urn:ngsi-ld:BeeHive:01",
        "!name;integer==143, 1, urn:ngsi-ld:BeeHive:02"
    )
    fun `queryEntities should retrieve entities according to q parameter via POST query`(
        q: String,
        expectedCount: Int,
        expectedListOfEntities: String?
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI)
                    ),
                    q = parseQQuery(q).shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
        if (expectedListOfEntities != null)
            assertThat(expectedListOfEntities.split(",")).containsAll(entitiesIds.toListOfString())
    }

    @Test
    fun `queryEntities should retrieve entities according to jsonKeys via POST query`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI)
                    ),
                    q = parseQQuery("jsonProp[aString]==\"flow monitoring\"").shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS,
                    jsonKeys = setOf("jsonProp")
                ),
                null
            )

        assertEquals(1, entitiesIds.size)
        assertThat(entitiesIds).contains(entity02Uri)
    }

    @Test
    fun `queryEntities should retrieve entities according to expandValues via POST query`() = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromPost(
                    entitySelectors = listOf(
                        EntitySelector(id = null, idPattern = null, typeSelection = BEEHIVE_IRI)
                    ),
                    q = parseQQuery("category==\"BeeHive\"").shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS,
                    expandValues = setOf("category")
                ),
                null
            )

        assertEquals(1, entitiesIds.size)
        assertThat(entitiesIds).contains(entity01Uri)
    }

    @ParameterizedTest
    @CsvSource(
        "propWithJsonSub.jsonSub[sensor]==\"S01\", 1, urn:ngsi-ld:BeeHive:01",
        "propWithJsonSub.jsonSub[sensor]==\"S02\", 1, urn:ngsi-ld:BeeHive:02",
        "propWithJsonSub.jsonSub[reading]==7.3, 1, urn:ngsi-ld:BeeHive:01",
        "propWithJsonSub.jsonSub[reading]==3.1, 1, urn:ngsi-ld:BeeHive:02",
        "propWithJsonSub.jsonSub[sensor]==\"S99\", 0, "
    )
    fun `queryEntities should retrieve entities according to q parameter with json property sub-attribute`(
        q: String,
        expectedCount: Int,
        expectedListOfEntities: String?
    ) = runTest {
        val entitiesIds =
            entityQueryService.queryEntities(
                EntitiesQueryFromGet(
                    typeSelection = BEEHIVE_IRI,
                    q = parseQQuery(q).shouldSucceedAndResult(),
                    paginationQuery = PaginationQuery(limit = 30, offset = 0),
                    contexts = APIC_COMPOUND_CONTEXTS,
                    jsonKeys = setOf("propWithJsonSub")
                ),
                null
            )

        assertEquals(expectedCount, entitiesIds.size)
        if (expectedListOfEntities != null)
            assertThat(expectedListOfEntities.split(",")).containsAll(entitiesIds.toListOfString())
    }
}
