-- The snapshot source (#252). run.sh rebuilds it with snapshot_round: 2, which
-- moves customer 1 to another region and deletes customer 3, so the next
-- snapshot run has a change, an unchanged row and a hard delete to record.
{% set round = var('snapshot_round', 1) | int %}
select * from (values
    (1, {{ "'east'" if round >= 2 else "'north'" }}, timestamp {{ "'2026-02-01 00:00:00'" if round >= 2 else "'2026-01-01 00:00:00'" }}),
    (2, 'south', timestamp '2026-01-01 00:00:00')
    {%- if round < 2 %},
    (3, 'west', timestamp '2026-01-01 00:00:00')
    {%- endif %}
) as t(customer_id, region, updated_at)
