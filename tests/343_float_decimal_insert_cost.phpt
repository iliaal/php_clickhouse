--TEST--
Prices of 4 and 15 digits insert into a Decimal column without a string conversion
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$c->execute("CREATE DATABASE IF NOT EXISTS test");
$c->execute("DROP TABLE IF EXISTS test.t_343");
$c->execute("CREATE TABLE test.t_343 (d Decimal(18,2)) ENGINE=Null");

/* The conversion leaves no trace but its CPU time: least of five inserts. */
$cost = function (float $value) use ($c) {
    $rows = array_fill(0, 50000, [$value]);
    $least = INF;
    for ($i = 0; $i < 5; ++$i) {
        $before = getrusage();
        $c->insert("test.t_343", ["d"], $rows);
        $after = getrusage();
        $least = min($least, ($after["ru_utime.tv_sec"] - $before["ru_utime.tv_sec"]) * 1e6
            + $after["ru_utime.tv_usec"] - $before["ru_utime.tv_usec"]);
    }
    return $least;
};
$converted = $cost(12345678901234.56);
foreach ([19.99, -9999999999999.99] as $value) {
    $direct = $cost($value);
    echo $value < 0 ? "15 digits: " : "4 digits: ",
        $direct * 3 < $converted ? "direct" : "converted ($direct of $converted us)", "\n";
}
$c->execute("DROP TABLE test.t_343");
?>
--EXPECT--
4 digits: direct
15 digits: direct
