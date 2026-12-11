--TEST--
ClickHouse TSV text runs preserve escapes in cells and column names
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());
$stream = fopen('php://memory', 'w+b');
$query = <<<'SQL'
SELECT
    unhex('5C090A0D00616263005C') AS "heading\tpast",
    'ordinary text' AS plain,
    '' AS empty,
    unhex('C3A9FF') AS binary,
    CAST(NULL AS Nullable(String)) AS nil
SQL;
var_dump($c->selectToStream($query, [], $stream, 'TSVWithNames'));
rewind($stream);
$output = stream_get_contents($stream);
fclose($stream);

$escaped = '\\\\' . '\t' . '\n' . '\r' . '\0' . 'abc' . '\0' . '\\\\';
$header = 'heading\tpast' . "\tplain\tempty\tbinary\tnil\n";
$row = $escaped . "\tordinary text\t\t\xC3\xA9\xFF\t" . '\N' . "\n";
var_dump($output === $header . $row);
?>
--EXPECT--
int(1)
bool(true)
