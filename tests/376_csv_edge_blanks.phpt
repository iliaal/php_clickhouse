--TEST--
selectToStream() CSV keeps empty strings and edge spaces and tabs when ClickHouse loads it
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());

function export376($c, $sql, $format) {
    $fp = fopen("php://memory", "w+");
    $c->selectToStream($sql, [], $fp, $format);
    rewind($fp);
    $text = stream_get_contents($fp);
    fclose($fp);
    return $text;
}
function literal376($text) {
    return "'" . addcslashes($text, "\\'") . "'";
}
function print_lines376($csv) {
    foreach (explode("\r\n", $csv, -1) as $line) echo json_encode($line), "\n";
}

// Only the text that an unquoted field would lose gains quotes.
print_lines376(export376($c, "SELECT arrayJoin(['', ' ', 'a ', ' a', '\\ta', 'a\\t', 'a b', 'a\\tb', '\\\\N']) AS v, 1", "CSV"));
print_lines376(export376($c, "SELECT NULL AS ` edge `, 2 AS `mid dle`", "CSVWithNames"));

// ClickHouse's own CSV reader returns every value.
$values = ["", "\0", "\v", "\f"];
foreach ([1, 2, 7, 8, 62, 63, 64, 65, 100] as $length) {
    foreach ([" ", "\t"] as $blank) {
        $values[] = str_repeat($blank, $length);
        $values[] = $blank . str_repeat("x", $length - 1);
        $values[] = str_repeat("x", $length - 1) . $blank;
        $values[] = $blank . str_repeat("y", $length) . '",' . $blank;
    }
}
$list = "[NULL, " . implode(", ", array_map("literal376", $values)) . "]";
foreach (["String", "Nullable(String)", "LowCardinality(String)", "LowCardinality(Nullable(String))", "FixedString(110)"] as $type) {
    $nullable = strpos($type, "Nullable") !== false;
    $source = "SELECT i, CAST(" . ($nullable ? "v" : "assumeNotNull(v)") . " AS $type) AS v"
        . " FROM (SELECT arrayJoin(arrayZip(range(" . (count($values) + 1) . "), $list)) AS p, p.1 AS i, p.2 AS v)"
        . ($nullable ? "" : " WHERE i > 0");
    foreach (["CSV" => "i, v", "CSVWithNames" => "v, i"] as $format => $columns) {
        $structure = $columns === "i, v" ? "i UInt64, v $type" : "v $type, i UInt64";
        $csv = export376($c, "SELECT $columns FROM ($source)", $format);
        $rows = $c->select("SELECT i, v FROM format($format, '$structure', " . literal376($csv) . ") ORDER BY i");
        $lost = 0;
        foreach ($rows as $row) {
            $want = $row["i"] ? $values[$row["i"] - 1] : null;
            if ($type === "FixedString(110)") $want = rtrim($want, "\0");
            if ($row["v"] !== $want) $lost++;
        }
        echo "$type $format: ", count($rows) === count($values) + (int)$nullable ? "all rows" : "rows missing", ", $lost changed\n";
    }
}
$enum = "Enum8(\\'\\' = 0, \\' a\\' = 1, \\'b\\t\\' = 2)";
$csv = export376($c, "SELECT CAST(arrayJoin([0, 1, 2]) AS " . stripslashes(str_replace("\\t", "\t", $enum)) . ") AS v", "CSV");
echo json_encode($c->select("SELECT v FROM format(CSV, 'v $enum', " . literal376($csv) . ")", [], ClickHouse::FETCH_COLUMN)), "\n";
?>
--EXPECT--
"\"\",1"
"\" \",1"
"\"a \",1"
"\" a\",1"
"\"\ta\",1"
"\"a\t\",1"
"a b,1"
"a\tb,1"
"\"\\N\",1"
"\" edge \",mid dle"
"\\N,2"
String CSV: all rows, 0 changed
String CSVWithNames: all rows, 0 changed
Nullable(String) CSV: all rows, 0 changed
Nullable(String) CSVWithNames: all rows, 0 changed
LowCardinality(String) CSV: all rows, 0 changed
LowCardinality(String) CSVWithNames: all rows, 0 changed
LowCardinality(Nullable(String)) CSV: all rows, 0 changed
LowCardinality(Nullable(String)) CSVWithNames: all rows, 0 changed
FixedString(110) CSV: all rows, 0 changed
FixedString(110) CSVWithNames: all rows, 0 changed
[""," a","b\t"]
