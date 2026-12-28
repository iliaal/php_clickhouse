--TEST--
ClickHouseException getters release property hook results
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php
if (PHP_VERSION_ID < 80400) die('skip property hooks require PHP 8.4');
?>
--FILE--
<?php
class HookMetadataException extends ClickHouseException {
    public int $server_code { get => 42; }
    public ?string $server_name { get => str_repeat('s', 4096); }
    public ?string $query_id { get => str_repeat('q', 4096); }
}
$e = new HookMetadataException;
var_dump($e->getServerCode());
foreach (['getServerName' => 's', 'getQueryId' => 'q'] as $method => $letter) {
    $expected = str_repeat($letter, 4096);
    $e->$method();
    $before = memory_get_usage();
    $correct = true;
    for ($i = 0; $i < 128; $i++) {
        $value = $e->$method();
        $correct = $correct && $value === $expected;
        unset($value);
    }
    echo $method, ': ', $correct ? 'correct' : 'wrong', ', ',
        memory_get_usage() - $before < 65536 ? 'released' : 'leaked', "\n";
}
?>
--EXPECT--
int(42)
getServerName: correct, released
getQueryId: correct, released
