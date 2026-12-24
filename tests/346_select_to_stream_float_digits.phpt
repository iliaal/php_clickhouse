--TEST--
selectToStream() writes floats that read back as the select() value, at any precision setting
--INI--
precision=14
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$sql = "SELECT toFloat64(123456789012.34) AS digits14, toFloat64(1234567890123.45) AS digits15,
               toFloat64(12345678901234.56) AS digits16, 0.1 + 0.2 AS digits17,
               -toFloat64(1.7976931348623157e308) AS lowest, toFloat64(5e-324) AS denormal,
               toFloat64(9007199254740991) AS whole, toFloat64(1e17) AS e17, toFloat64(0.0001) AS e_4,
               toFloat64(0.00001) AS e_5, toFloat32(0.1) AS f32,
               toNullable(toFloat64(1234567890123.45)) AS nullable";
$row = $c->select($sql)[0];
foreach (["14", "5", "17", "-1"] as $precision) {
    ini_set("precision", $precision);
    foreach (["TSV" => "\t", "CSV" => ","] as $format => $separator) {
        $fp = fopen("php://memory", "w+");
        $c->selectToStream($sql, [], $fp, $format);
        rewind($fp);
        $cells = explode($separator, rtrim(stream_get_contents($fp)));
        if ($precision === "14" && $format === "TSV") {
            echo implode("\n", $cells), "\n";
        }
        $same = array_map("floatval", $cells) === array_values($row);
        echo "precision $precision $format: ", $same ? "same floats" : "changed", "\n";
    }
}
?>
--EXPECT--
123456789012.34
1234567890123.45
12345678901234.56
0.30000000000000004
-1.7976931348623157E+308
5.0E-324
9007199254740991
1.0E+17
0.0001
1.0E-5
0.10000000149011612
1234567890123.45
precision 14 TSV: same floats
precision 14 CSV: same floats
precision 5 TSV: same floats
precision 5 CSV: same floats
precision 17 TSV: same floats
precision 17 CSV: same floats
precision -1 TSV: same floats
precision -1 CSV: same floats
