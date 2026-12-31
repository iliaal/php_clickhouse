--TEST--
ClickHouse TSV export preserves long runs, escaped bytes and headings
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
    return strtr($value, ["\\" => "\\\\", "\t" => '\t', "\n" => '\n', "\r" => '\r', "\0" => '\0']);
};
$values = ['', '\N', "\0", "\xff", "\0,\0", "\\", "\t", "\r\n"];
foreach ([1, 7, 8, 9, 63, 64, 65, 127, 128, 256, 4096] as $length) {
    $plain = str_repeat('x', $length);
    $values[] = $plain;
    foreach (["\\", "\t", "\n", "\r", "\0", "\xff", ',', '"'] as $special) {
        foreach (array_unique([0, min(7, $length - 1), min(8, $length - 1),
            intdiv($length, 2), $length - 1]) as $offset) {
            $values[] = substr_replace($plain, $special, $offset, 1);
        }
        $values[] = str_repeat($special, $length);
        $values[] = substr(str_repeat($special . 'x', $length), 0, $length);
    }
    $values[] = $plain . "\t" . $plain . "\\" . $plain . "\0";
    $values[] = $plain . "\t\n\r\\\0" . $plain;
}
// Many escape-separated runs defeat an unbounded memchr scan of the
// suffix. Cover each escaped byte and both sides of the scan window.
foreach ([7, 8, 63, 64, 65, 255, 256, 257, 511, 512] as $gap) {
    foreach (["\\", "\t", "\n", "\r", "\0"] as $special) {
        foreach ([4096, 8192, 16384] as $size) {
            $values[] = str_repeat(str_repeat('x', $gap) . $special,
                intdiv($size, $gap + 1));
        }
    }
}
$values[] = str_repeat(str_repeat("x", 63) . "\n", 16384);
$values[] = implode('', array_map('chr', range(0, 255)));
$values[] = null;
$header = str_repeat('dispatch', 10) . "\tline\nnext\\suffix";
$c->execute('CREATE DATABASE IF NOT EXISTS test');
$c->execute('DROP TABLE IF EXISTS test.tsv_long_escape_runs');
$c->execute('CREATE TABLE test.tsv_long_escape_runs (id UInt32, value Nullable(String)) ENGINE=Memory');
try {
    $rows = [];
    foreach ($values as $i => $value) $rows[] = [$i, $value];
    $c->insert('test.tsv_long_escape_runs', ['id', 'value'], $rows);
    $quoted = strtr($header, ["\\" => "\\\\", "\t" => '\t', "\n" => '\n']);
    $query = 'SELECT value AS `' . $quoted . '` FROM test.tsv_long_escape_runs ORDER BY id';
    foreach (['TSV', 'TSVWithNames', 'TabSeparated', 'TabSeparatedWithNames'] as $format) {
        $fp = fopen('php://memory', 'w+b');
        $count = $c->selectToStream($query, [], $fp, $format);
        rewind($fp);
        $actual = stream_get_contents($fp);
        fclose($fp);
        $expected = (strpos($format, 'WithNames') !== false ? $escape($header) . "\n" : '')
            . implode("\n", array_map($escape, $values)) . "\n";
        if ($count !== count($values) || $actual !== $expected) {
            throw new RuntimeException($format . ' byte mismatch');
        }
    }
} finally {
    $c->execute('DROP TABLE test.tsv_long_escape_runs');
}
echo "OK\n";
?>
--EXPECT--
OK
