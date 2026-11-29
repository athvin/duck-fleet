{{ config(materialized='view') }}
{% if execute %}
  {% set relation = adapter.get_relation(database='lake', schema='target', identifier='Quoted View') %}
  {% if relation is none or not relation.is_view %}
    {{ exceptions.raise_compiler_error('expected target."Quoted View"') }}
  {% endif %}
{% endif %}
select v from target."Quoted View"
