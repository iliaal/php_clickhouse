--TEST--
Floating point array reads preserve scalar bit conversions, nesting and streamed row shapes
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . '/_clickhouse.inc'; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . '/_clickhouse.inc';
$c = new ClickHouse(clickhouse_test_config());
function valueBits352($v) {
    if (is_float($v)) return ['float',bin2hex(pack('e', $v))];
    if (is_array($v)) return array_map('valueBits352', $v);
    return $v;
}
function check352($actual, $expected, string $label) {
    if (valueBits352($actual) !== valueBits352($expected)) {
        throw new RuntimeException($label);
    }
}
// Include explicit negative zero, subnormal, finite rounding, infinity and NaN.
$f32 = [
    "reinterpretAsFloat32(toUInt32(0))",
    "reinterpretAsFloat32(toUInt32(2147483648))",
    "reinterpretAsFloat32(toUInt32(1))",
    "toFloat32(0.1)", "toFloat32(-123456.75)", "toFloat32('inf')", "toFloat32('-inf')", "toFloat32('nan')",
];
$f64 = [
    "reinterpretAsFloat64(toUInt64(0))",
    "reinterpretAsFloat64(toUInt64('9223372036854775808'))",
    "reinterpretAsFloat64(toUInt64(1))",
    "toFloat64(0.1)", "toFloat64(-1234567890123.45)", "toFloat64('inf')", "toFloat64('-inf')", "toFloat64('nan')",
];
$expr32 = '[' . implode(',', $f32) . ']';
$expr64 = '[' . implode(',', $f64) . ']';
$scalar32 = array_values($c->select('SELECT ' . implode(',', $f32))[0]);
$scalar64 = array_values($c->select('SELECT ' . implode(',', $f64))[0]);
check352(pack('e', $scalar32[1]), pack('e', -0.0), 'Float32 sign');
check352(pack('e', $scalar64[1]), pack('e', -0.0), 'Float64 sign');
if (!is_nan($scalar32[7]) || !is_nan($scalar64[7]) || !is_infinite($scalar32[5]) || !is_infinite($scalar64[5])) {
    throw new RuntimeException('special values');
}
$sql = "SELECT toUInt8(number) AS id, if(number=0, [], $expr32) AS f, if(number=0, [], $expr64) AS d FROM numbers(3) ORDER BY id";
$expected = [['id'=>0,'f'=>[],'d'=>[]],['id'=>1,'f'=>$scalar32,'d'=>$scalar64],['id'=>2,'f'=>$scalar32,'d'=>$scalar64]];
check352($c->select($sql), $expected, 'select');
check352(iterator_to_array($c->selectStream($sql), false), $expected, 'stream');
$rows = [];
$c->selectStreamCallback($sql, static function (array $row) use (&$rows) { $rows[] = $row; });
check352($rows, $expected, 'callback');
check352($c->select("SELECT if(number=0, [], $expr32) AS f FROM numbers(3) ORDER BY number", [], ClickHouse::FETCH_COLUMN), [[], $scalar32, $scalar32], 'column');
check352($c->select("SELECT $expr64", [], ClickHouse::FETCH_ONE), $scalar64, 'one');
check352($c->select("SELECT number AS id, $expr32 AS f FROM numbers(2) ORDER BY id", [], ClickHouse::FETCH_KEY_PAIR), [$scalar32,$scalar32], 'key pair');
check352($c->selectStatement("SELECT $expr64")->fetchOne(), $scalar64, 'statement');
$nested = $c->select("SELECT [$expr32, [], [toFloat32(-2.5)]] AS n, [toNullable(toFloat64(-1.25)),NULL] AS nu, [NULL,toNullable(toFloat32(-2.5))] AS nuf, tuple($expr64,$expr32) AS t, [toInt32(-1),toInt32(123)] AS i, [toInt64(-1),toInt64(123)] AS l")[0];
check352($nested, ['n'=>[$scalar32,[],[-2.5]],'nu'=>[-1.25,null],'nuf'=>[null,-2.5],'t'=>[$scalar64,$scalar32],'i'=>[-1,123],'l'=>[-1,123]], 'nested and integer siblings');
// The inner float array must not bypass the recursive depth cap.
foreach (['Float32', 'Float64'] as $kind) {
    $valid = str_repeat('[', 31) . "to$kind(1.25)" . str_repeat(']', 31);
    $value = $c->select("SELECT $valid AS a")[0]['a'];
    for ($i = 0; $i < 31; $i++) {
        if (!is_array($value) || count($value) !== 1) throw new RuntimeException('depth boundary');
        $value = $value[0];
    }
    check352($value, 1.25, 'depth boundary value');
    try {
        $c->select("SELECT [$valid] AS a");
        throw new RuntimeException('depth cap bypassed');
    } catch (ClickHouseException $e) {
        check352($e->getMessage(), 'ClickHouse column nested-type depth exceeds limit', 'depth error');
    }
}
echo "OK\n";
?>
--EXPECT--
OK
