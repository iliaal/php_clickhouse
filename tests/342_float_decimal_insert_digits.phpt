--TEST--
PHP floats inserted into Decimal columns keep their digits
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--INI--
precision=14
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$c->execute("CREATE DATABASE IF NOT EXISTS test");
$store = function (string $type, $value) use ($c) {
    $c->execute("DROP TABLE IF EXISTS test.t_342");
    $c->execute("CREATE TABLE test.t_342 (d $type) ENGINE=Memory");
    try {
        $c->insert("test.t_342", ["d"], [[$value]]);
    } catch (ClickHouseException $e) {
        return $e->getMessage();
    }
    return $c->select("SELECT toString(d) FROM test.t_342", [], ClickHouse::FETCH_ONE);
};
foreach ([
    "money" => ["Decimal(18,2)", 1234567890123.45],
    "negative" => ["Decimal(18,2)", -1234567890123.45],
    "15 digits" => ["Decimal(18,2)", 9999999999999.99],
    "16 digits" => ["Decimal(18,2)", 12345678901234.56],
    "16 digits, short" => ["Decimal(18,2)", 88579483230580.1],
    "17 digits" => ["Decimal(18,2)", 123456789012345.67],
    "128 bits" => ["Decimal(38,2)", -1234567890123.45],
    "array" => ["Array(Decimal(18,2))", [1234567890123.45, 0.5]],
    "nullable" => ["Nullable(Decimal(18,2))", 1234567890123.45],
    "small" => ["Decimal(18,8)", 0.00001],
    "small, 38 decimals" => ["Decimal(38,38)", 1.5e-7],
    "smallest" => ["Decimal(38,22)", 1.0e-22],
    "one digit" => ["Decimal(38,38)", 7.0e-38],
    "no noise" => ["Decimal(38,20)", 0.1],
    "no noise, 38 decimals" => ["Decimal(38,38)", 0.1],
    "whole" => ["Decimal(18,2)", 1.0e14],
    "whole past 2^53" => ["Decimal(38,2)", 18014398509481992.0],
    "whole past 2^64" => ["Decimal(38,0)", 2.0 ** 70],
    "negative zero" => ["Decimal(9,2)", -0.0],
    "sum" => ["Decimal(9,2)", 0.1 + 0.2],
    "large sum" => ["Decimal(18,2)", 1234567890123.4 + 0.05],
    "rounded" => ["Decimal(18,2)", 1234567890123.456],
    "in range" => ["Decimal(5,2)", 999.99],
    "out of range" => ["Decimal(5,2)", 1000.0],
    "out of range, 16 digits" => ["Decimal(16,4)", 1234567890123.45],
    "too fine" => ["Decimal(18,2)", 0.005],
    "too small" => ["Decimal(18,2)", 1.0e-20],
    "infinite" => ["Decimal(18,2)", -INF],
    "huge" => ["Decimal(38,0)", 1.0e300],
] as $name => [$type, $value]) {
    echo $name, ": ", $store($type, $value), "\n";
}
/* These two values no longer depend on the precision setting. */
foreach (["5", "17"] as $precision) {
    ini_set("precision", $precision);
    echo "precision $precision: ", $store("Decimal(18,2)", 1234567.89), ", ", $store("Decimal(18,2)", 0.1 + 0.2), "\n";
}
/* The other native insert paths use the same conversion. */
$c->execute("DROP TABLE test.t_342");
$c->execute("CREATE TABLE test.t_342 (d Decimal(18,2)) ENGINE=Memory");
$c->insertAssoc("test.t_342", [["d" => 1234567890123.45]]);
$c->writeStart("test.t_342", ["d"]);
$c->write([[1234567890123.46]]);
$c->writeEnd();
echo json_encode($c->select("SELECT toString(d) s FROM test.t_342 ORDER BY d", [], ClickHouse::FETCH_COLUMN)), "\n";
$c->execute("DROP TABLE test.t_342");
?>
--EXPECT--
money: 1234567890123.45
negative: -1234567890123.45
15 digits: 9999999999999.99
16 digits: 12345678901234.56
16 digits, short: 88579483230580.1
17 digits: 123456789012345.67
128 bits: -1234567890123.45
array: [1234567890123.45,0.5]
nullable: 1234567890123.45
small: 0.00001
small, 38 decimals: 0.00000015
smallest: 0.0000000000000000000001
one digit: 0.00000000000000000000000000000000000007
no noise: 0.1
no noise, 38 decimals: 0.1
whole: 100000000000000
whole past 2^53: 18014398509481992
whole past 2^64: 1180591620717411303424
negative zero: 0
sum: 0.3
large sum: 1234567890123.45
rounded: 1234567890123.46
in range: 999.99
out of range: Decimal value exceeds the range of its Decimal precision/scale
out of range, 16 digits: Decimal value exceeds the range of its Decimal precision/scale
too fine: Decimal value has more fractional digits than the column scale allows
too small: Decimal value is not a valid decimal number
infinite: Decimal value is not a valid decimal number
huge: Decimal value exceeds the range of its Decimal precision/scale
precision 5: 1234567.89, 0.3
precision 17: 1234567.89, 0.3
["1234567890123.45","1234567890123.46"]
