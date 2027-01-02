-- Key used to order the entities by the value of an attribute (TS 104 175 §7.6.2.2).
-- The instance is in expanded form: an attribute instance, or a value when it comes from a trailing path or a core
-- member. The datatype is null for a null value, everything is null for a missing attribute.
CREATE OR REPLACE FUNCTION entity_ordering_key(
    instance jsonb,
    OUT datatype int,
    OUT number numeric,
    OUT string text,
    OUT other jsonb
)
LANGUAGE plpgsql STABLE STRICT PARALLEL SAFE
AS $$
DECLARE
    element jsonb := COALESCE(
        instance -> 'https://uri.etsi.org/ngsi-ld/hasValue',
        instance -> 'https://uri.etsi.org/ngsi-ld/hasObject',
        instance -> 'https://uri.etsi.org/ngsi-ld/hasLanguageMap' -> 0,
        instance -> 'https://uri.etsi.org/ngsi-ld/hasVocab',
        instance -> 'https://uri.etsi.org/ngsi-ld/hasJSON',
        instance -> 'https://uri.etsi.org/ngsi-ld/hasValueList',
        instance -> 'https://uri.etsi.org/ngsi-ld/hasObjectList',
        instance
    );
    value_type text;
BEGIN
    -- a one-element array is stored like a single value, except in lists and JSON values
    IF jsonb_typeof(element) = 'array' THEN
        IF jsonb_array_length(element) = 1 THEN
            element := element -> 0;
        END IF;
    END IF;
    value_type := element ->> '@type';
    element := COALESCE(
        element -> '@list',
        element -> '@value',
        CASE WHEN element = jsonb_build_object('@id', element -> '@id') THEN element -> '@id' END,
        element
    );

    CASE jsonb_typeof(element)
        WHEN 'number' THEN
            datatype := 1;
            number := element::numeric;
        WHEN 'string' THEN
            string := element #>> '{}';
            datatype := CASE
                WHEN value_type = 'https://uri.etsi.org/ngsi-ld/DateTime' THEN 8
                WHEN value_type = 'https://uri.etsi.org/ngsi-ld/Date' THEN 7
                WHEN value_type = 'https://uri.etsi.org/ngsi-ld/Time' THEN 6
                -- stored as WKT but its value is a GeoJSON object
                WHEN instance -> '@type' ? 'https://uri.etsi.org/ngsi-ld/GeoProperty' THEN 3
                ELSE 2
            END;
            IF datatype = 8 AND pg_input_is_valid(string, 'timestamptz') THEN
                number := extract(epoch FROM string::timestamptz);
            END IF;
        WHEN 'boolean' THEN
            datatype := 5;
            number := element::boolean::int;
        ELSE
            datatype := CASE jsonb_typeof(element) WHEN 'object' THEN 3 WHEN 'array' THEN 4 END;
            other := element;
    END CASE;
END;
$$;
