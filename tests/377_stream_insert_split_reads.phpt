--TEST--
insertFromStream reads the same cells wherever a read splits them
--EXTENSIONS--
clickhouse
--SKIPIF--
<?php require __DIR__ . "/_clickhouse.inc"; clickhouse_skip_if_no_server(); ?>
--FILE--
<?php
require __DIR__ . "/_clickhouse.inc";
class SplitStream
{
    public $context;
    public static $text;
    public static $size;
    private $at = 0;
    public function stream_open($path, $mode, $options, &$opened_path)
    {
        return true;
    }
    public function stream_read($count)
    {
        $read = (string)substr(self::$text, $this->at, min($count, self::$size));
        $this->at += strlen($read);
        return $read;
    }
    public function stream_eof()
    {
        return $this->at >= strlen(self::$text);
    }
}
stream_wrapper_register("split377", "SplitStream");
$c = new ClickHouse(clickhouse_test_config());
$c->execute("CREATE DATABASE IF NOT EXISTS test");
$c->execute("DROP TABLE IF EXISTS test.stream_split_reads");
$c->execute("CREATE TABLE test.stream_split_reads (a Nullable(String), b Nullable(String), c Nullable(String)) ENGINE = Memory");

function insert_split($c, $format, $text, $size)
{
    $c->execute("TRUNCATE TABLE test.stream_split_reads");
    SplitStream::$text = $text;
    SplitStream::$size = $size;
    $stream = fopen("split377://x", "rb");
    try {
        $count = $c->insertFromStream("test.stream_split_reads", ["a", "b", "c"], $stream, $format);
    } catch (ClickHouseException $e) {
        return $e->getMessage();
    } finally {
        fclose($stream);
    }
    $rows = $c->select("SELECT a, b, c FROM test.stream_split_reads");
    return $count === count($rows) ? array_map("array_values", $rows) : "count $count";
}

/* Longer than the 256 bytes the cell buffer starts with, twice over. */
$long = str_repeat("long cell ", 60);
$quotes = str_repeat('"', 600);
$tabs = str_repeat("\t", 600);
$cases = [
    "CSV cells" => ["CSV",
        "1,two words,3.5\n" .
        "\"q\",\"a,b\",\"c\nd\"\r\n" .
        "\"say \"\"hi\"\"\",\"\"\"\",\"\"\n" .
        ",in\"side,\\N\r" .
        "\"\\N\",\\Nx,\\\n" .
        "$long,\"$long\",\"\"\"$long\"\n" .
        "x,\"$quotes$quotes\",\"z\"",
        [
            ["1", "two words", "3.5"],
            ["q", "a,b", "c\nd"],
            ['say "hi"', '"', ""],
            ["", 'in"side', null],
            ["\\N", "\\Nx", "\\"],
            [$long, $long, "\"$long"],
            ["x", $quotes, "z"],
        ]],
    "TSV cells" => ["TSV",
        "1\ttwo words\t3.5\r\n" .
        "a\\tb\tc\\nd\te\\\\\r\n" .
        "\t\"q\"\t\\N\r" .
        "\\N\tx\\N\t\\qz\n" .
        "$long\t\\t$long\t$long\n" .
        "x\t" . str_repeat("\\t", 600) . "\tz\\",
        [
            ["1", "two words", "3.5"],
            ["a\tb", "c\nd", "e\\"],
            ["", '"q"', null],
            [null, "x\\N", "qz"],
            [$long, "\t$long", $long],
            ["x", $tabs, "z\\"],
        ]],
    /* In reads of 2 and of 4 bytes, the last read holds only the last cell, and
     * the read before it left a comma right after that in the read buffer. */
    "CSV last cell" => ["CSV", "a,b,c\nd,e,f", [["a", "b", "c"], ["d", "e", "f"]]],
    "CSV last quoted cell" => ["CSV", "abc,b,c\nd,e,\"f\"", [["abc", "b", "c"], ["d", "e", "f"]]],
    "CSV text after a quote" => ["CSV", "a,\"b\"c,d\n",
        "insertFromStream: malformed CSV - byte after closing quote must be ',', newline, or end of input"],
    "CSV open quote" => ["CSV", "a,b,\"c\n", "insertFromStream: unterminated quoted CSV cell at EOF"],
    "CSV short row" => ["CSV", "a,\"b\"\n", "insertFromStream: row has 2 cells but 3 columns were declared"],
    "TSV text after \\N" => ["TSV", "a\t\\Nb\tc\n",
        "insertFromStream: TSV `\\N` is the whole-cell NULL marker and cannot be followed by other data"],
];
foreach ($cases as $name => list($format, $text, $expected)) {
    $wrong = [];
    /* Every size up to 64 bytes, then the whole text in one read. */
    foreach (array_merge(range(1, 64), [strlen($text)]) as $size) {
        $got = insert_split($c, $format, $text, $size);
        if ($got !== $expected) $wrong[$size] = $got;
    }
    echo "$name: ", $wrong ? "wrong at " . implode(",", array_keys($wrong)) . " " . json_encode(reset($wrong)) : "ok", "\n";
}
$c->execute("DROP TABLE test.stream_split_reads");

/* A cell of up to 32768 bytes that is read whole with a separator after it
 * skips the cell buffer. A longer cell, or the last one of a row, grows the
 * buffer to at least its size, which the peak shows. */
$c->execute("DROP TABLE IF EXISTS test.stream_cell_copy");
$c->execute("CREATE TABLE test.stream_cell_copy (a String, b String) ENGINE = Null");
$ballast = [];
function insert_peak($c, $format, $text)
{
    global $ballast;
    /* Start above every earlier peak. */
    $ballast[] = str_repeat("b", 1 << 20);
    $stream = fopen("php://memory", "w+b");
    fwrite($stream, $text);
    rewind($stream);
    $before = memory_get_usage();
    $c->insertFromStream("test.stream_cell_copy", ["a", "b"], $stream, $format);
    fclose($stream);
    return memory_get_peak_usage() - $before;
}
foreach ([["CSV", ",", ""], ["CSV", ",", "\""], ["TSV", "\t", ""]] as list($format, $separator, $quote)) {
    foreach ([32768 => true, 32769 => false] as $size => $wanted) {
        $cell = $quote . str_repeat("x", $size) . $quote;
        $less = insert_peak($c, $format, "1$separator$cell\n") - insert_peak($c, $format, "$cell{$separator}1\n");
        $ok = ($less > 16384) === $wanted || getenv("USE_ZEND_ALLOC") === "0";
        echo $quote ? "quoted " : "", "$format cell of $size bytes: ", $ok ? "ok" : "$less bytes less", "\n";
    }
}
$c->execute("DROP TABLE test.stream_cell_copy");
?>
--EXPECT--
CSV cells: ok
TSV cells: ok
CSV last cell: ok
CSV last quoted cell: ok
CSV text after a quote: ok
CSV open quote: ok
CSV short row: ok
TSV text after \N: ok
CSV cell of 32768 bytes: ok
CSV cell of 32769 bytes: ok
quoted CSV cell of 32768 bytes: ok
quoted CSV cell of 32769 bytes: ok
TSV cell of 32768 bytes: ok
TSV cell of 32769 bytes: ok
