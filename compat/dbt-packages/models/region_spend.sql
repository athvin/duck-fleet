-- The unit-test target (#251): a join and an aggregate, so the test exercises
-- two mocked inputs and a computed column type.
select
    c.region,
    count(*) as orders,
    sum(o.amount) as spend
from {{ ref('orders') }} o
join {{ ref('customers') }} c using (customer_id)
group by c.region
