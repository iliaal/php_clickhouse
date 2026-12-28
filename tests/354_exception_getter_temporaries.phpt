--TEST--
ClickHouseException getters release temporary values returned by __get
--EXTENSIONS--
clickhouse
--FILE--
<?php
class MagicMetadataException extends ClickHouseException {
    public function __get($name) {
        return str_repeat('x', 4096);
    }
}
$e = new MagicMetadataException;
unset($e->server_name, $e->query_id);
foreach (['getServerName', 'getQueryId'] as $method) {
    $e->$method();
    $before = memory_get_usage();
    $correct = true;
    for ($i = 0; $i < 128; $i++) {
        $value = $e->$method();
        $correct = $correct && $value === str_repeat('x', 4096);
        unset($value);
    }
    echo $method, ': ', $correct ? 'correct' : 'wrong', ', ',
        memory_get_usage() - $before < 65536 ? 'released' : 'leaked', "\n";
}

class ReferenceMetadataException extends ClickHouseException {
    public function &__get($name) {
        $value = $name === 'server_code' ? 42 : str_repeat('r', 4096);
        return $value;
    }
}
$reference = new ReferenceMetadataException;
unset($reference->server_code, $reference->server_name, $reference->query_id);
foreach (['getServerCode', 'getServerName', 'getQueryId'] as $method) {
    $expected = $method === 'getServerCode' ? 42 : str_repeat('r', 4096);
    $iterations = $method === 'getServerCode' ? 4096 : 128;
    $reference->$method();
    $before = memory_get_usage();
    $correct = true;
    for ($i = 0; $i < $iterations; $i++) {
        $value = $reference->$method();
        $correct = $correct && $value === $expected;
        unset($value);
    }
    echo $method, ' reference: ', $correct ? 'correct' : 'wrong', ', ',
        memory_get_usage() - $before < 65536 ? 'released' : 'leaked', "\n";
}

$plain = new ClickHouseException;
var_dump($plain->getServerCode(), $plain->getServerName(), $plain->getQueryId());
$code = &$plain->server_code;
$name = &$plain->server_name;
$id = &$plain->query_id;
$code = 42;
$name = 'server';
$id = 'query';
var_dump($plain->getServerCode(), $plain->getServerName(), $plain->getQueryId());

class ThrowingMetadataException extends ClickHouseException {
    public function __get($name) {
        throw new RuntimeException($name);
    }
}
$throwing = new ThrowingMetadataException;
unset($throwing->server_code, $throwing->server_name, $throwing->query_id);
foreach (['getServerCode', 'getServerName', 'getQueryId'] as $method) {
    try {
        $throwing->$method();
    } catch (RuntimeException $error) {
        echo $error->getMessage(), "\n";
    }
}
?>
--EXPECT--
getServerName: correct, released
getQueryId: correct, released
getServerCode reference: correct, released
getServerName reference: correct, released
getQueryId reference: correct, released
int(0)
NULL
NULL
int(42)
string(6) "server"
string(5) "query"
server_code
server_name
query_id
