{{ config(meta={'platform': var('sized_test_platform', {'cpu': 1, 'memory': '1Gi', 'disk': '2Gi', 'tags': {'suite': 'package-compat'}})}) }}
select order_id
from {{ ref('orders_enriched') }}
where amount < 0
