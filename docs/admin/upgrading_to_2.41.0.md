# Upgrading to 2.41.0

## Language tags in the `q` query language

Stellio now supports the `langProperties` parameter of ETSI TS 104 175 V1.2.1, clause 7.2.3.2: a comma-separated list
of the LanguageProperties (short names or URIs) whose trailing path in a `q` query is a language tag. It is accepted
as a URL parameter in Query Entities and Query Temporal Evolution of Entities, and as a member of a query sent with
POST and of a subscription.

For an attribute named in `langProperties`, `street[fr]=="Grand Place"` matches the value in French,
`street[@none]` the value without a language and `street[*]` any language. A trailing path that is not a language tag
returns a 400 `BadRequestData` error.

For any other attribute, the trailing path is now always read as a list of JSON member names. Previous versions read
a bracketed language tag as a language for any LanguageProperty: queries such as `street[fr]=="Grand Place"` have to
add `langProperties=street` to keep matching.

## Ordering of the entities

Strings and ids are now ordered with the ICU root collation, as required by ETSI TS 104 175 V1.2.1, clause 7.6.2.1.
Previous versions compared their bytes: for instance, `Zebra` came before `apple`, it now comes after it.

All the types of attributes can now be used in `orderBy`. Previous versions only ordered by the values of the Properties
and the objects of the Relationships: entities with any other type of attribute were returned last, in no defined order.

When the values have different datatypes, they are ordered as required by ETSI TS 104 175 V1.2.1, clause 7.6.2.2:
numbers, strings, objects, arrays, booleans, times, dates, datetimes. `desc` also reverses the order of the datatypes.
Null values, then entities without the attribute, always come last. In detail:

- for an attribute with several instances (different `datasetId`s), only the first stored one is compared;
- a LanguageProperty is ordered by the first stored string of its `languageMap`. To order by one language, such as
  `orderBy=street[fr]`, add `langProperties=street`;
- arrays are ordered by their size, then by their items; the collation does not apply to the strings they contain;
- to order by a member of a JsonProperty, such as `orderBy=address[city]`, add `jsonKeys=address`;
- a Property whose value is an array with only one item is ordered like this item, use a ListProperty to avoid this.

This has a cost for the queries having an `orderBy` on an attribute, with or without the `collation` parameter. It grows
with the number of entities matching the query, whatever the page size, as they all have to be sorted: about 1 ms more
per 1,000 matching entities and per attribute in `orderBy` in our measures with very small entities, and no extra cost
with entities of 9 kB, as reading them takes most of the time. Ordering by `id` is much less affected, and queries
without `orderBy` are not affected.

Stellio now also supports the `collation` parameter, as a URL parameter in Query Entities and Query Temporal Evolution
of Entities, and as a member of `ordering` in a query sent with POST. Its value is a language tag, such as `sv` or
`und-u-kn`. A collation that is not valid, or not available in the database, returns a 400 `BadRequestData` error.

The collations shipped with PostgreSQL (one per language or region, such as `sv`, `de` or `fr-CA`) are available without
any configuration. Any other one, for instance with options such as `und-u-kn` (digits ordered by their numeric value),
has to be created beforehand by an administrator, in the schema of each tenant that needs it (`public` for the default
tenant). Its name has to be the language tag followed by `-x-icu`:

```sql
CREATE COLLATION public."und-u-kn-x-icu" (provider = icu, locale = 'und-u-kn', deterministic = false);
```
