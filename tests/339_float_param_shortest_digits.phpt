--TEST--
Fractional floats bind to Decimal, DateTime64 and String parameters with their shortest digits
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$text = function (string $type, $value) use ($c) {
    return $c->select("SELECT toString({v:$type})", ["v" => $value], ClickHouse::FETCH_ONE);
};
foreach ([
    ["Decimal(10,2)", 19.99],
    ["Decimal(10,2)", -0.29],
    ["Decimal(38,10)", 1.0e-7],
    ["Nullable(Decimal(10,2))", 4.35],
    ["Array(Decimal(10,2))", [0.29, 19.99, 0.5]],
    ["Array(Array(Decimal(10,2)))", [[4.35], [1.1, 2.0]]],
    ["DateTime64(3, 'UTC')", 1700000000.123],
    ["DateTime64(6, 'UTC')", 1700000000.123456],
    ["String", 0.1],
    ["Array(String)", [0.1, 1.0e-7]],
    /* Shortest digits would send 18014398509481990 for this whole float. */
    ["UInt64", 18014398509481992.0],
    ["Int64", -18014398509481992.0],
    ["Decimal(18,0)", 18014398509481992.0],
    ["Array(UInt64)", [18014398509481992.0, 3.0]],
    ["String", 99999999999999984.0],
] as [$type, $value]) {
    echo $type, ": ", $text($type, $value), "\n";
}

/* The server's default float parser reads the shortest text 1.86 one bit off. */
foreach ([" Float64", "Nullable( Float64)", "LowCardinality(Float64)", "Double", "Array(Float64)"] as $type) {
    $array = $type === "Array(Float64)";
    $sql = $array ? "SELECT {v:$type}[1]" : "SELECT CAST({v:$type} AS Float64)";
    $value = $c->select($sql, ["v" => $array ? [1.86] : 1.86], ClickHouse::FETCH_ONE,
        "", ["allow_suspicious_low_cardinality_types" => 1]);
    echo $type, ": ", $value === 1.86 ? "same" : "changed", "\n";
}
foreach ([NAN, INF, -INF] as $value) {
    echo $text("Float64", $value), "\n";
}
?>
--EXPECT--
Decimal(10,2): 19.99
Decimal(10,2): -0.29
Decimal(38,10): 0.0000001
Nullable(Decimal(10,2)): 4.35
Array(Decimal(10,2)): [0.29,19.99,0.5]
Array(Array(Decimal(10,2))): [[4.35],[1.1,2]]
DateTime64(3, 'UTC'): 2023-11-14 22:13:20.123
DateTime64(6, 'UTC'): 2023-11-14 22:13:20.123456
String: 0.1
Array(String): ['0.1','1.0e-7']
UInt64: 18014398509481992
Int64: -18014398509481992
Decimal(18,0): 18014398509481992
Array(UInt64): [18014398509481992,3]
String: 99999999999999984
 Float64: same
Nullable( Float64): same
LowCardinality(Float64): same
Double: same
Array(Float64): same
nan
inf
-inf
