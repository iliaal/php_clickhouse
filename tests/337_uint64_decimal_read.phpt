--TEST--
Unsigned integer results preserve decimal digits and PHP integer boundaries in scalar, nested and stream output
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());
$digits = [
    '0', '1', '99', '100', '2147483647', '2147483648',
    '4294967295', '4294967296', '999999999999999999',
    '9223372036854775807', '9223372036854775808',
    '9999999999999999999', '10000000000000000000',
    '10000000000000000001', '18446744073709551614',
    '18446744073709551615',
];
$expected = array_map(static function ($value) {
    $max = (string)PHP_INT_MAX;
    return strlen($value) < strlen($max)
        || (strlen($value) === strlen($max) && strcmp($value, $max) <= 0)
        ? (int)$value : $value;
}, $digits);
$values = '[' . implode(',', array_map(static function ($value) {
    return "toUInt64('$value')";
}, $digits)) . ']';
$sql = "SELECT arrayJoin($values) AS event_id ORDER BY event_id";
var_dump(array_column($c->select($sql), 'event_id') === $expected);
var_dump($c->select($sql, [], ClickHouse::FETCH_COLUMN) === $expected);
var_dump($c->select("SELECT toUInt64('18446744073709551615')", [], ClickHouse::FETCH_ONE) === $expected[15]);
var_dump($c->selectStatement($sql)->fetchColumn() === $expected);
$iterated = [];
foreach ($c->selectStream($sql) as $item) {
    $iterated[] = $item['event_id'];
}
var_dump($iterated === $expected);
$callbackValues = [];
$c->selectStreamCallback($sql, static function (array $item) use (&$callbackValues) {
    $callbackValues[] = $item['event_id'];
});
var_dump($callbackValues === $expected);
$row = $c->select("SELECT $values AS ids, tuple(toUInt64('18446744073709551615'), toUInt32('4294967295')) AS t")[0];
var_dump($row['ids'] === $expected);
var_dump($row['t'] === [$expected[15], $expected[6]]);
foreach (['TSV', 'CSV'] as $format) {
    $fp = fopen('php://memory', 'w+');
    $count = $c->selectToStream($sql, [], $fp, $format);
    rewind($fp);
    $newline = $format === 'CSV' ? "\r\n" : "\n";
    var_dump($count === count($digits) && stream_get_contents($fp) === implode($newline, $digits) . $newline);
    fclose($fp);
}
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
bool(true)
