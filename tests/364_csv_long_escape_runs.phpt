--TEST--
ClickHouse CSV export preserves long escaped text and column-name bytes
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());
$escape = static function ($value) {
    if ($value === null) return '\N';
    if ($value === '\N' || strpbrk($value, "\",\r\n") !== false || $value !== trim($value, " \t") || $value === '') {
        return '"' . str_replace('"', '""', $value) . '"';
    }
    return $value;
};
$values = ['', '\N', "\0", "\xff", "\0,\0", "\\", "\t", "\r\n"];
foreach ([1, 7, 8, 9, 63, 64, 65, 127, 128, 256, 4096] as $length) {
    $plain = str_repeat('x', $length);
    $values[] = $plain;
    foreach (['"', ',', "\n", "\r", "\0", "\xff", '\\'] as $special) {
        foreach (array_unique([0, min(7, $length - 1), min(8, $length - 1),
            intdiv($length, 2), $length - 1]) as $offset) {
            $values[] = substr_replace($plain, $special, $offset, 1);
        }
    }
    $values[] = str_repeat('"', $length);
    $values[] = substr(str_repeat('"a', $length), 0, $length);
    $values[] = str_repeat('z', $length) . '"a""' . str_repeat('y', $length);
    $values[] = str_repeat('z', $length) . '"' . str_repeat('b', 8) . '"';
}
$values[] = implode('', array_map('chr', range(0, 255)));
$values[] = null;
$header = str_repeat('dispatch', 10) . ', "label"';
$c->execute('CREATE DATABASE IF NOT EXISTS test');
$c->execute('DROP TABLE IF EXISTS test.csv_long_escape_runs');
$c->execute('CREATE TABLE test.csv_long_escape_runs (id UInt32, value Nullable(String)) ENGINE=Memory');
try {
    $rows = [];
    foreach ($values as $i => $value) $rows[] = [$i, $value];
    $c->insert('test.csv_long_escape_runs', ['id', 'value'], $rows);
    $query = 'SELECT value AS `' . $header . '` FROM test.csv_long_escape_runs ORDER BY id';
    foreach (['CSV', 'CSVWithNames'] as $format) {
        $fp = fopen('php://memory', 'w+b');
        $count = $c->selectToStream($query, [], $fp, $format);
        rewind($fp);
        $actual = stream_get_contents($fp);
        fclose($fp);
        $expected = ($format === 'CSVWithNames' ? $escape($header) . "\r\n" : '')
            . implode("\r\n", array_map($escape, $values)) . "\r\n";
        if ($count !== count($values) || $actual !== $expected) {
            throw new RuntimeException($format . ' byte mismatch');
        }
    }
} finally {
    $c->execute('DROP TABLE test.csv_long_escape_runs');
}
echo "OK\n";
?>
--EXPECT--
OK
