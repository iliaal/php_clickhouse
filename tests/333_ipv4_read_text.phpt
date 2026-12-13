--TEST--
IPv4 reads print every octet width in every position, as the server's toString() does
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
require __DIR__ . "/_clickhouse.inc";
clickhouse_skip_if_no_server();
?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";

$c = new ClickHouse(clickhouse_test_config());
// Each octet position gets one-, two- and three-digit values, including
// the 9/10, 99/100 and 255 edges.
$addresses = ['0.0.0.0', '255.255.255.255'];
foreach ([0, 9, 10, 99, 100, 199, 200, 255] as $octet) {
    for ($position = 0; $position < 4; ++$position) {
        $parts = [1, 22, 133, 4];
        $parts[$position] = $octet;
        $addresses[] = implode('.', $parts);
    }
}
$list = "['" . implode("','", $addresses) . "']";
$sql = "SELECT toIPv4(a) AS ip, [toIPv4(a)] AS ips, toNullable(toIPv4(a)) AS maybe, " .
    "toString(toIPv4(a)) AS server FROM (SELECT arrayJoin($list) AS a)";

$rows = $c->select($sql);
$bad = 0;
foreach ($rows as $row) {
    if ($row['ip'] !== $row['server'] || $row['ips'] !== [$row['server']] || $row['maybe'] !== $row['server']) {
        ++$bad;
        echo "mismatch: ", var_export($row, true), "\n";
    }
}
echo count($rows), " rows, ", $bad, " mismatches\n";
var_dump(array_column($rows, 'ip') === $addresses);
var_dump($c->selectStatement($sql)->toArray() === $rows);
var_dump(iterator_to_array($c->selectStream($sql)) === $rows);

$stream = fopen('php://temp', 'w+');
$c->selectToStream("SELECT toIPv4(a) FROM (SELECT arrayJoin($list) AS a)", [], $stream, 'TabSeparated');
rewind($stream);
var_dump(stream_get_contents($stream) === implode("\n", $addresses) . "\n");
fclose($stream);
?>
--EXPECT--
34 rows, 0 mismatches
bool(true)
bool(true)
bool(true)
bool(true)
