--TEST--
Float inserts into DateTime64 and Time64 store the tick the float stands for
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . "/_clickhouse.inc";
clickhouse_skip_if_no_server();
$c = new ClickHouse(clickhouse_test_config());
try {
    $c->execute("CREATE DATABASE IF NOT EXISTS test");
    $c->execute("DROP TABLE IF EXISTS test._time_probe");
    $c->execute("CREATE TABLE test._time_probe (t Time64(3)) ENGINE = Memory");
    $c->execute("DROP TABLE test._time_probe");
} catch (ClickHouseException $e) {
    print "skip ClickHouse build does not support Time64";
    exit;
}
?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";

$c = new ClickHouse(clickhouse_test_config());
$c->execute("CREATE DATABASE IF NOT EXISTS test");

/* Inserts (float)$text for each text and returns the stored ticks as strings. */
function stored_ticks(ClickHouse $c, string $type, array $texts): array
{
    $c->execute("DROP TABLE IF EXISTS test.float_ticks");
    $c->execute("CREATE TABLE test.float_ticks (id UInt32, t $type) ENGINE = Memory");
    $rows = [];
    foreach ($texts as $id => $text) {
        $rows[] = [$id, (float) $text];
    }
    $c->insert("test.float_ticks", ["id", "t"], $rows);
    $ticks = [];
    foreach ($c->select("SELECT t FROM test.float_ticks ORDER BY id") as $row) {
        $ticks[] = (string) $row["t"];
    }
    return $ticks;
}

/* 200 whole ticks per precision and start second, written as decimal text. */
foreach (["Time64" => [0, 86000], "DateTime64" => [1073741824, 1790000000]] as $type => $starts) {
    for ($precision = 1; $precision <= 6; $precision++) {
        $texts = $expected = [];
        foreach ($starts as $start) {
            for ($i = 0; $i < 200; $i++) {
                $fraction = sprintf("%0{$precision}d", $i * 7919 % 10 ** $precision);
                $texts[] = ($start + $i) . "." . $fraction;
                $expected[] = ltrim(($start + $i) . $fraction, "0") ?: "0";
            }
        }
        $wrong = count(array_diff_assoc($expected, stored_ticks($c, "$type($precision)", $texts)));
        echo "$type($precision): ", count($texts), " values, $wrong wrong\n";
    }
}

echo "neighbors: ", implode(" ", stored_ticks($c, "Time64(3)", ["260.815", "260.816", "260.817"])), "\n";
echo "negative: ", implode(" ", stored_ticks($c, "Time64(3)", ["-260.815", "-260.816", "-260.817"])), "\n";
/* 260.81599999999994 is the float just below 260.816. */
echo "finer: ", implode(" ", stored_ticks($c, "Time64(3)", ["1.9999", "-1.9999", "260.81599999999994"])), "\n";
echo "precision 0: ", implode(" ", stored_ticks($c, "Time64(0)", ["1.9", "2.0", "-1.9"])), "\n";

$c->execute("DROP TABLE test.float_ticks");
$c->execute("CREATE TABLE test.float_ticks (n Nullable(Time64(3)), a Array(Time64(3)), "
    . "p Tuple(Time64(3), DateTime64(3, 'UTC')), m Map(String, Time64(3))) ENGINE = Memory");
$c->insert("test.float_ticks", ["n", "a", "p", "m"],
    [[260.816, [260.816, 1.9999], [260.816, 1073741824.123], [["k", 260.816]]]]);
$row = $c->select("SELECT n, a, p, m FROM test.float_ticks", [],
    ClickHouse::DATE_AS_STRINGS | ClickHouse::MAP_AS_PAIRS)[0];
echo json_encode($row), "\n";

$c->execute("DROP TABLE test.float_ticks");
?>
--EXPECT--
Time64(1): 400 values, 0 wrong
Time64(2): 400 values, 0 wrong
Time64(3): 400 values, 0 wrong
Time64(4): 400 values, 0 wrong
Time64(5): 400 values, 0 wrong
Time64(6): 400 values, 0 wrong
DateTime64(1): 400 values, 0 wrong
DateTime64(2): 400 values, 0 wrong
DateTime64(3): 400 values, 0 wrong
DateTime64(4): 400 values, 0 wrong
DateTime64(5): 400 values, 0 wrong
DateTime64(6): 400 values, 0 wrong
neighbors: 260815 260816 260817
negative: -260815 -260816 -260817
finer: 1999 -1999 260815
precision 0: 1 2 -1
{"n":"00:04:20.816","a":["00:04:20.816","00:00:01.999"],"p":["00:04:20.816","2004-01-10 13:37:04.123"],"m":[["k","00:04:20.816"]]}
