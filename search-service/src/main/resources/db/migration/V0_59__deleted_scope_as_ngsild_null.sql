update scope_history
    set value = '["urn:ngsi-ld:null"]'::jsonb
    where time_property = 'DELETED_AT'
    and value = '[]'::jsonb;
