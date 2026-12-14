select id, sequence, value from {{ source('synthetic', 'observations') }}
