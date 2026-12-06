--TEST--
ClickHouse result formatting preserves decimal scale and 128-bit magnitudes
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";

$c = new ClickHouse(clickhouse_test_config());
$sql = <<<'SQL'
SELECT
    toDecimal32('-0.04', 2) AS fee,
    toDecimal64('99999999999999.9999', 4) AS balance,
    [toDecimal64('-3.1250', 4), toDecimal64(0, 4)] AS adjustments,
    toDecimal128('1844674407370955.1615', 4) AS last_narrow,
    toDecimal128('-1844674407370955.1616', 4) AS first_wide,
    toDecimal128('0.00000000000000000000000000000000000001', 38) AS padding,
    toInt128('-170141183460469231731687303715884105728') AS signed_min,
    toUInt128('340282366920938463463374607431768211455') AS unsigned_max
SQL;
$rows = $c->select($sql);
var_dump($rows === $c->selectStatement($sql)->toArray());
echo json_encode($rows[0]), "\n";
?>
--EXPECT--
bool(true)
{"fee":"-0.04","balance":"99999999999999.9999","adjustments":["-3.1250","0.0000"],"last_narrow":"1844674407370955.1615","first_wide":"-1844674407370955.1616","padding":"0.00000000000000000000000000000000000001","signed_min":"-170141183460469231731687303715884105728","unsigned_max":"340282366920938463463374607431768211455"}
