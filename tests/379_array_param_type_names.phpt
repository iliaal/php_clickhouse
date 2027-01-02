--TEST--
PHP arrays bind to Array parameters whose type has spaces or a number type's other name
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
$c = new ClickHouse(clickhouse_test_config());

function bound($c, string $type, $value): string
{
    try {
        return $c->select("SELECT toString({v:$type})", ["v" => $value], ClickHouse::FETCH_ONE);
    } catch (ClickHouseException $e) {
        return rtrim(strtok($e->getMessage(), "(,"));
    }
}

/* The ASCII bytes the server's lexer takes as spaces, around names and brackets. */
foreach ([" ", "\t", "\n", "\v", "\f", "\r", " \n\t"] as $s) {
    $got = [
        bound($c, "{$s}Array(UInt32)", [1, 2]),
        bound($c, "Array{$s}(UInt32)", [1, 2]),
        bound($c, "Array({$s}UInt32)", [1, 2]),
        bound($c, "Array(UInt32{$s})", [1, 2]),
        bound($c, "Array(UInt32){$s}", [1, 2]),
        bound($c, "Array({$s}Nullable{$s}({$s}UInt32{$s}){$s})", [1, null]),
        bound($c, "Array({$s}LowCardinality{$s}({$s}String{$s}){$s})", ["a'b"]),
        bound($c, "Array({$s}Array{$s}({$s}TINYINT{$s}UNSIGNED{$s}){$s})", [[1], []]),
    ];
    echo json_encode($s), ": ", implode(" ", $got), "\n";
}

/* The number names in system.data_type_families, with up to three spellings each. */
$families = $c->select("SELECT name, if(alias_to = '', name, alias_to) AS type, case_insensitive AS ci
    FROM system.data_type_families WHERE match(type, '^(U?Int[0-9]+|B?Float[0-9]+|Decimal[0-9]*)\$')");
$checked = 0;
foreach ($families as $row) {
    $arguments = $row["type"] === "Decimal" ? "(9,2)" : (strncmp($row["type"], "Decimal", 7) ? "" : "(2)");
    $names = $row["ci"] ? [$row["name"], strtolower($row["name"]), ucfirst(strtolower($row["name"]))] : [$row["name"]];
    foreach ($names as $name) {
        foreach ([[1, "0"], []] as $value) {
            $got = bound($c, "Array($name$arguments)", $value);
            if ($got !== ($value ? "[1,0]" : "[]")) echo "$name: $got\n";
            $checked++;
        }
    }
}
echo "number names: ", $checked > 200 ? "checked" : "only $checked", "\n";

/* Quoted elements; FixedString and BYTEA start like FIXED and BYTE. */
foreach (["FixedString(1)", "BINARY(1)", "Enum8('1'=1)", "BYTEA"] as $type) {
    echo $type, ": ", bound($c, "Array($type)", ["1"]), "\n";
}

echo "boolean: ", bound($c, "Array(boolean)", [true, "yes"]), "\n";
echo "text: ", bound($c, "Array(BIGINT)", ["1], [2"]), "\n";
echo "text, spaces: ", bound($c, "Array( UInt32 )", ["1)"]), "\n";
echo "null: ", bound($c, "Array( BIGINT )", [null]), "\n";
foreach ([" Nullable( UInt32 )", "Arrays(UInt32)", "Array(UInt32) NULL", "A"] as $type) {
    echo $type, ": ", bound($c, $type, [1]), "\n";
}
echo "no element type: ", bound($c, "Array()", [1]), " / ", bound($c, "Array", [1]), " / ", bound($c, "Array(", [1]), "\n";
?>
--EXPECT--
" ": [1,2] [1,2] [1,2] [1,2] [1,2] [1,NULL] ['a\'b'] [[1],[]]
"\t": [1,2] [1,2] [1,2] [1,2] [1,2] [1,NULL] ['a\'b'] [[1],[]]
"\n": [1,2] [1,2] [1,2] [1,2] [1,2] [1,NULL] ['a\'b'] [[1],[]]
"\u000b": [1,2] [1,2] [1,2] [1,2] [1,2] [1,NULL] ['a\'b'] [[1],[]]
"\f": [1,2] [1,2] [1,2] [1,2] [1,2] [1,NULL] ['a\'b'] [[1],[]]
"\r": [1,2] [1,2] [1,2] [1,2] [1,2] [1,NULL] ['a\'b'] [[1],[]]
" \n\t": [1,2] [1,2] [1,2] [1,2] [1,2] [1,NULL] ['a\'b'] [[1],[]]
number names: checked
FixedString(1): ['1']
BINARY(1): ['1']
Enum8('1'=1): ['1']
BYTEA: ['1']
boolean: [true,true]
text: non-numeric element in a numeric Array typed parameter
text, spaces: non-numeric element in a numeric Array typed parameter
null: NULL element in non-Nullable Array typed parameter
 Nullable( UInt32 ): PHP array value requires an Array
Arrays(UInt32): PHP array value requires an Array
Array(UInt32) NULL: PHP array value requires an Array
A: PHP array value requires an Array
no element type: PHP array value requires an Array / PHP array value requires an Array / PHP array value requires an Array
