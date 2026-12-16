CREATE UNLOGGED TABLE faucet_copy_bench AS
SELECT n::bigint AS id,
       (n % 30000)::smallint AS small_value,
       (n % 2000000000)::integer AS int_value,
       (n::bigint * 1000000007) AS big_value,
       CASE WHEN n % 17 <> 0 THEN (n / 10000.0)::numeric(18,4) END AS amount,
       (n * 0.125)::double precision AS ratio,
       md5(n::text) AS short_text,
       CASE WHEN n % 11 <> 0 THEN repeat(md5((n * 17)::text), 4) END AS long_text,
       TIMESTAMPTZ '2020-01-01 00:00:00+00' + n * INTERVAL '1 second' AS happened_at,
       DATE '2020-01-01' + (n % 1825) AS happened_on,
       n % 3 = 0 AS active,
       CASE WHEN n % 13 <> 0 THEN jsonb_build_object('id', n, 'active', n % 3 = 0) END AS payload
FROM generate_series(1, 10000000) AS g(n);
ALTER TABLE faucet_copy_bench ADD PRIMARY KEY (id);
ANALYZE faucet_copy_bench;
