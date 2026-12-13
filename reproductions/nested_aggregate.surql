REMOVE TABLE IF EXISTS nested_aggregate;
DEFINE TABLE nested_aggregate SCHEMALESS;
CREATE nested_aggregate:one SET bucket = 'example', x = 1, y = 4;
CREATE nested_aggregate:two SET bucket = 'example', x = 5, y = 3;

SELECT math::min([x, y]) AS row_min FROM nested_aggregate ORDER BY id;
SELECT bucket, math::max(math::min([x, y])) AS largest_row_min FROM nested_aggregate GROUP BY bucket;
SELECT bucket, math::max(row_min) AS largest_row_min FROM (SELECT bucket, math::min([x, y]) AS row_min FROM nested_aggregate) GROUP BY bucket;
