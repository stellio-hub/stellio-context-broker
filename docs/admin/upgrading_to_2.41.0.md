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
