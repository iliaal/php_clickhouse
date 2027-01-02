--TEST--
A float bound to a REAL or SINGLE parameter is sent with 17 digits, as for Float32
--EXTENSIONS--
clickhouse
--FILE--
<?php
require __DIR__ . "/_wire_mock.inc";

/* The server's answers do not show the digits, so read them off the wire. */
function sent(string $type, $value): string
{
    $file = tempnam(sys_get_temp_dir(), "clickhouse-param-");
    wire_run(wire_default_hello_hex(), "05", function ($client) use ($type, $value) {
        return $client->select("SELECT {v:$type}", ["v" => $value]);
    }, $file);
    $bytes = file_get_contents($file);
    unlink($file);
    if (strpos($bytes, "0.10000000000000001") !== false) return "17 digits";
    return strpos($bytes, "0.1") !== false ? "shortest" : "missing";
}

foreach (["Float32", "REAL", "Real", "SINGLE", "single", "Nullable(Real)", "Nullable( SINGLE )"] as $type) {
    echo $type, ": ", sent($type, 0.1), "\n";
}
foreach (["Array(REAL)", "Array(Array(Single))"] as $type) {
    echo $type, ": ", sent($type, $type === "Array(REAL)" ? [0.1] : [[0.1]]), "\n";
}
foreach (["\tREAL", "REAL\n"] as $type) {
    echo json_encode($type), ": ", sent($type, 0.1), "\n";
}
/* Neither name is a float type here. */
foreach (["DateTime64(3, 'America/Montreal')", "Decimal(10,2)"] as $type) {
    echo $type, ": ", sent($type, 0.1), "\n";
}
?>
--EXPECT--
Float32: 17 digits
REAL: 17 digits
Real: 17 digits
SINGLE: 17 digits
single: 17 digits
Nullable(Real): 17 digits
Nullable( SINGLE ): 17 digits
Array(REAL): 17 digits
Array(Array(Single)): 17 digits
"\tREAL": 17 digits
"REAL\n": 17 digits
DateTime64(3, 'America/Montreal'): shortest
Decimal(10,2): shortest
