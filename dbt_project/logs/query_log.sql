-- created_at: 2025-09-27T19:12:25.871911100+00:00
-- dialect: unknown
-- node_id: not available
-- desc: dbt run query
select * from (
{
SELECT * FROM a
) as __preview_sbq__ limit 1000;
