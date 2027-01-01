/*
  +----------------------------------------------------------------------+
  | php_clickhouse                                                       |
  +----------------------------------------------------------------------+
  | Copyright (c) 1997-2026 The PHP Group                                |
  +----------------------------------------------------------------------+
  | This source file is subject to version 3.01 of the PHP license,      |
  | that is bundled with this package in the file LICENSE, and is        |
  | available through the world-wide-web at the following url:           |
  | http://www.php.net/license/3_01.txt                                  |
  | If you did not receive a copy of the PHP license and are unable to   |
  | obtain it through the world-wide-web, please send a note to          |
  | license@php.net so we can mail you a copy immediately.               |
  +----------------------------------------------------------------------+
  | Author: Ilia Alshanetsky <ilia@ilia.ws>                              |
  +----------------------------------------------------------------------+
*/
#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#include "ch_types.h"
#include "ch_wide.h"
#include "ext/json/php_json.h"
#include "main/snprintf.h"
#include <inttypes.h>
#include <string.h>

#ifdef PHP_WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#endif

enum { CH_READ_MAX_DEPTH = 32, CH_READ_MAX_JSON_BYTES = 16 * 1024 * 1024, CH_READ_MAX_SHARED = 2048 };

static int ch_read_value_context(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, unsigned depth, bool sliced, ch_read_cache *cache);

static int ch_read_error(const char *message)
{
	if (!EG(exception)) {
		zend_throw_exception(clickhouse_exception_ce, message, 0);
	}
	return FAILURE;
}

static int ch_read_type_error(const char *prefix, const chc_type *type)
{
	size_t length = 0;
	const char *name = chc_type_name(type, &length);
	if (!EG(exception)) {
		zend_string *message = zend_string_alloc(strlen(prefix) + length, 0);
		memcpy(ZSTR_VAL(message), prefix, strlen(prefix));
		if (length) memcpy(ZSTR_VAL(message) + strlen(prefix), name, length);
		ZSTR_VAL(message)[ZSTR_LEN(message)] = '\0';
		zend_throw_exception(clickhouse_exception_ce, ZSTR_VAL(message), 0);
		zend_string_release(message);
	}
	return FAILURE;
}

static void ch_read_signed(zval *out, int64_t value)
{
	if (value >= (int64_t)ZEND_LONG_MIN && value <= (int64_t)ZEND_LONG_MAX) {
		ZVAL_LONG(out, (zend_long)value);
	} else {
		char buffer[32];
		int length = snprintf(buffer, sizeof(buffer), "%" PRId64, value);
		ZVAL_STRINGL(out, buffer, (size_t)length);
	}
}

static void ch_read_unsigned(zval *out, uint64_t value)
{
	if (value <= (uint64_t)ZEND_LONG_MAX) {
		ZVAL_LONG(out, (zend_long)value);
	} else {
		char buffer[40];
		size_t length = ch_u128_format(ch_u128_from_u64(value), buffer);
		ZVAL_STRINGL(out, buffer, length);
	}
}

static uint64_t ch_read_le(const unsigned char *bytes, size_t width)
{
	uint64_t value = 0;
	for (size_t i = 0; i < width; ++i) value |= (uint64_t)bytes[i] << (i * 8);
	return value;
}

static int64_t ch_read_i64(const unsigned char *bytes, size_t width)
{
	uint64_t value = ch_read_le(bytes, width);
	uint64_t sign = UINT64_C(1) << (width * 8 - 1);
	if (!(value & sign)) return (int64_t)value;
	uint64_t mask = width == 8 ? UINT64_MAX : (UINT64_C(1) << (width * 8)) - 1;
	return -1 - (int64_t)((~value) & mask);
}

static zend_always_inline double ch_read_float32(const unsigned char *bytes)
{
	uint32_t bits = (uint32_t)ch_read_le(bytes, 4);
	float value;
	memcpy(&value, &bits, sizeof(value));
	return (double)value;
}

static zend_always_inline double ch_read_float64(const unsigned char *bytes)
{
	uint64_t bits = ch_read_le(bytes, 8);
	double value;
	memcpy(&value, &bits, sizeof(value));
	return value;
}

static int ch_read_fixed(const chc_column *column, size_t row, size_t width,
	const unsigned char **bytes)
{
	if (column->layout != CHC_COL_FIXED || column->fixed.elem_size != width ||
		row >= column->n_rows || (width && (!column->fixed.data || row > SIZE_MAX / width))) {
		return ch_read_error("Fixed column read: row or element width is outside the column data");
	}
	*bytes = width ? (const unsigned char *)column->fixed.data + row * width : (const unsigned char *)"";
	return SUCCESS;
}

static int ch_read_string_view(const chc_column *column, size_t row,
	const char **bytes, size_t *length)
{
	if (column->layout != CHC_COL_STRING || row >= column->n_rows || !column->str.offsets) {
		return ch_read_error("String read: row is outside the column data");
	}
	uint64_t begin = row ? column->str.offsets[row - 1] : 0;
	uint64_t end = column->str.offsets[row];
	if (end < begin || end > column->str.bytes || (end && !column->str.data)) {
		return ch_read_error("String read: element offsets are out of range");
	}
	*bytes = end ? (const char *)column->str.data + (size_t)begin : "";
	*length = (size_t)(end - begin);
	return SUCCESS;
}

static int ch_read_string(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags)
{
	const char *bytes;
	size_t length;
	if (chc_type_kind(type) == CHC_FIXED_STRING) {
		const unsigned char *fixed;
		length = chc_type_elem_size(type);
		if (ch_read_fixed(column, row, length, &fixed) == FAILURE) return FAILURE;
		bytes = (const char *)fixed;
		if (!(flags & SC_FETCH_FIXEDSTRING_BINARY)) {
			/* FixedString columns often store short codes in much wider
			 * slots. Skip whole zero words without reading before the cell,
			 * then locate the exact final nonzero byte. */
			while (length >= sizeof(uint64_t) && bytes[length - 1] == '\0') {
				uint64_t word;
				memcpy(&word, bytes + length - sizeof(word), sizeof(word));
				if (word != 0) break;
				length -= sizeof(word);
			}
			while (length && bytes[length - 1] == '\0') --length;
		}
	} else if (ch_read_string_view(column, row, &bytes, &length) == FAILURE) {
		return FAILURE;
	}
	ZVAL_STRINGL(out, bytes, length);
	return SUCCESS;
}

static int ch_read_json(zval *out, const chc_column *column, size_t row, zend_long flags)
{
	const char *bytes;
	size_t length;
	if (ch_read_string_view(column, row, &bytes, &length) == FAILURE) return FAILURE;
	if (!(flags & (SC_FETCH_JSON_AS_ARRAY | SC_FETCH_JSON_AS_OBJECT))) {
		ZVAL_STRINGL(out, bytes, length);
		return SUCCESS;
	}
	if (length > CH_READ_MAX_JSON_BYTES) {
		return ch_read_error("JSON read: cell exceeds maximum JSON decode size (16 MiB)");
	}
	/* The PHP scanner requires a NUL beyond the explicit string length. */
	zend_string *json = zend_string_init(bytes, length, 0);
	int result = php_json_decode(out, ZSTR_VAL(json), length,
		(flags & SC_FETCH_JSON_AS_ARRAY) != 0, PHP_JSON_PARSER_DEFAULT_DEPTH);
	zend_string_release(json);
	if (result == FAILURE) return ch_read_error("JSON read: failed to decode server JSON value");
	return SUCCESS;
}

static void ch_format_two_digits(char *out, unsigned value)
{
	out[0] = (char)('0' + value / 10);
	out[1] = (char)('0' + value % 10);
}

static int ch_format_epoch(char *buffer, size_t capacity, int64_t epoch, bool with_time)
{
	int64_t days = epoch / 86400;
	int64_t seconds = epoch % 86400;
	if (seconds < 0) { seconds += 86400; --days; }
	days += 719468;
	int64_t era = (days >= 0 ? days : days - 146096) / 146097;
	unsigned doe = (unsigned)(days - era * 146097);
	unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
	int64_t year = (int64_t)yoe + era * 400;
	unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
	unsigned mp = (5 * doy + 2) / 153;
	unsigned day = doy - (153 * mp + 2) / 5 + 1;
	unsigned month = mp < 10 ? mp + 3 : mp - 9;
	year += month <= 2;
	unsigned hour = (unsigned)(seconds / 3600);
	unsigned minute = (unsigned)((seconds / 60) % 60);
	unsigned second = (unsigned)(seconds % 60);
	/* Preserve printf's variable-width signed year outside the common range.
	 * Callers use explicit lengths; the fixed-width path needs no terminator. */
	if (year >= 0 && year <= 9999 && capacity >= (with_time ? 19u : 10u)) {
		ch_format_two_digits(buffer, (unsigned)year / 100);
		ch_format_two_digits(buffer + 2, (unsigned)year % 100);
		buffer[4] = '-';
		ch_format_two_digits(buffer + 5, month);
		buffer[7] = '-';
		ch_format_two_digits(buffer + 8, day);
		if (!with_time) return 10;
		buffer[10] = ' ';
		ch_format_two_digits(buffer + 11, hour);
		buffer[13] = ':';
		ch_format_two_digits(buffer + 14, minute);
		buffer[16] = ':';
		ch_format_two_digits(buffer + 17, second);
		return 19;
	}
	return with_time
		? snprintf(buffer, capacity, "%04" PRId64 "-%02u-%02u %02u:%02u:%02u",
			year, month, day, hour, minute, second)
		: snprintf(buffer, capacity, "%04" PRId64 "-%02u-%02u", year, month, day);
}

static int ch_read_temporal(zval *out, const chc_type *type, const unsigned char *bytes, zend_long flags)
{
	chc_kind kind = chc_type_kind(type);
	int64_t raw = (kind == CHC_DATE || kind == CHC_DATETIME)
		? (int64_t)ch_read_le(bytes, chc_type_elem_size(type))
		: ch_read_i64(bytes, chc_type_elem_size(type));
	int precision = (kind == CHC_DATETIME64 || kind == CHC_TIME64) ? chc_type_datetime64_scale(type) : 0;
	if (precision < 0 || precision > 9) {
		return ch_read_error(kind == CHC_DATETIME64 ? "DateTime64 precision out of spec range (0..9)" : "Time64 precision out of spec range (0..9)");
	}
	if (kind == CHC_DATE || kind == CHC_DATE32) raw *= 86400;
	if (!(flags & SC_FETCH_DATE_AS_STRINGS)) {
		ch_read_signed(out, raw);
		return SUCCESS;
	}
	char buffer[80];
	if (kind == CHC_DATE || kind == CHC_DATE32 || kind == CHC_DATETIME) {
		int written = ch_format_epoch(buffer, sizeof(buffer), raw, kind == CHC_DATETIME);
		if (written < 0 || (size_t)written >= sizeof(buffer)) return ch_read_error("date formatting failed");
		ZVAL_STRINGL(out, buffer, (size_t)written);
		return SUCCESS;
	}
	static const int64_t powers[] = {1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000};
	int64_t scale = powers[precision];
	uint64_t fraction;
	size_t length;
	if (kind == CHC_DATETIME64) {
		int64_t whole = raw / scale;
		int64_t rem = raw % scale;
		if (rem < 0) { rem += scale; --whole; }
		int written = ch_format_epoch(buffer, sizeof(buffer), whole, true);
		if (written < 0 || (size_t)written >= sizeof(buffer)) return ch_read_error("date formatting failed");
		length = (size_t)written;
		fraction = (uint64_t)rem;
	} else {
		uint64_t magnitude = raw < 0 ? UINT64_C(0) - (uint64_t)raw : (uint64_t)raw;
		uint64_t whole = magnitude / (uint64_t)scale;
		fraction = magnitude % (uint64_t)scale;
		uint64_t hours = whole / 3600;
		/* Normal Time/Time64 hours fit in two or three digits. The wire
		 * reader also accepts wider values, so retain printf for those. */
		if (hours < 1000) {
			length = 0;
			if (raw < 0) buffer[length++] = '-';
			if (hours >= 100) buffer[length++] = (char)('0' + hours / 100);
			ch_format_two_digits(buffer + length, (unsigned)(hours % 100));
			length += 2;
			buffer[length++] = ':';
			ch_format_two_digits(buffer + length, (unsigned)((whole / 60) % 60));
			length += 2;
			buffer[length++] = ':';
			ch_format_two_digits(buffer + length, (unsigned)(whole % 60));
			length += 2;
		} else {
			int written = snprintf(buffer, sizeof(buffer), "%s%02" PRIu64 ":%02" PRIu64 ":%02" PRIu64,
				raw < 0 ? "-" : "", hours, (whole / 60) % 60, whole % 60);
			if (written < 0 || (size_t)written >= sizeof(buffer)) return ch_read_error("time formatting failed");
			length = (size_t)written;
		}
	}
	if (precision) {
		size_t digits = (size_t)precision;
		if (digits + 1 >= sizeof(buffer) - length) return ch_read_error("time formatting failed");
		buffer[length++] = '.';
		/* The remainder is less than 10^precision, with precision at most nine. */
		uint32_t value = (uint32_t)fraction;
		for (size_t i = digits; i > 0; --i) {
			buffer[length + i - 1] = (char)('0' + value % 10);
			value /= 10;
		}
		length += digits;
	}
	ZVAL_STRINGL(out, buffer, length);
	return SUCCESS;
}

static int ch_read_decimal(zval *out, const chc_type *type, const unsigned char *bytes)
{
	size_t width = chc_type_elem_size(type);
	ch_uint128 value;
	bool negative;
	if (width == 16) {
		ch_u128_load_le(&value, bytes);
		negative = (value.hi >> 63) != 0;
	} else {
		int64_t signed_value = ch_read_i64(bytes, width);
		negative = signed_value < 0;
		value.lo = (uint64_t)signed_value;
		value.hi = negative ? UINT64_MAX : 0;
	}
	if (negative) value = ch_u128_negate(value);
	char buffer[64];
	size_t sign = negative ? 1 : 0;
	if (negative) buffer[0] = '-';
	size_t length = sign + ch_u128_format(value, buffer + sign);
	int scale = chc_type_decimal_scale(type);
	if (scale < 0 || scale > 38) return ch_read_error("Decimal scale out of supported range (max 38)");
	if (scale) {
		size_t digits = length - sign;
		if (digits <= (size_t)scale) {
			size_t padding = (size_t)scale + 1 - digits;
			memmove(buffer + sign + padding, buffer + sign, digits);
			memset(buffer + sign, '0', padding);
			length += padding;
		}
		size_t dot = length - (size_t)scale;
		memmove(buffer + dot + 1, buffer + dot, (size_t)scale);
		buffer[dot] = '.';
		++length;
	}
	ZVAL_STRINGL(out, buffer, length);
	return SUCCESS;
}

static zend_always_inline void ch_uuid_hex_reverse(char *out, const unsigned char *bytes, size_t count)
{
	static const char hex[] = "0123456789abcdef";
	for (size_t i = 0; i < count; ++i) {
		unsigned char byte = bytes[count - 1 - i];
		out[2 * i] = hex[byte >> 4];
		out[2 * i + 1] = hex[byte & 15];
	}
}

static void ch_read_uuid(zval *out, const unsigned char *bytes, zend_long flags)
{
	bool dashed = (flags & SC_FETCH_UUID_WITH_DASHES) != 0;
	zend_string *value = zend_string_alloc(dashed ? 36 : 32, 0);
	char *text = ZSTR_VAL(value);

	/* Wire UUIDs store their two 64-bit halves in little-endian order. */
	if (dashed) {
		ch_uuid_hex_reverse(text, bytes + 4, 4);
		text[8] = '-';
		ch_uuid_hex_reverse(text + 9, bytes + 2, 2);
		text[13] = '-';
		ch_uuid_hex_reverse(text + 14, bytes, 2);
		text[18] = '-';
		ch_uuid_hex_reverse(text + 19, bytes + 14, 2);
		text[23] = '-';
		ch_uuid_hex_reverse(text + 24, bytes + 8, 6);
	} else {
		ch_uuid_hex_reverse(text, bytes, 8);
		ch_uuid_hex_reverse(text + 16, bytes + 8, 8);
	}
	text[ZSTR_LEN(value)] = '\0';
	ZVAL_STR(out, value);
}

/* Same text as inet_ntop(AF_INET): four decimal octets with no leading
 * zeros. The wire value is a little-endian UInt32, so the first octet is
 * the last byte. */
static void ch_read_ipv4(zval *out, const unsigned char *bytes)
{
	char buffer[15];
	size_t length = 0;
	for (size_t i = 4; i-- > 0;) {
		unsigned octet = bytes[i];
		if (octet >= 100) buffer[length++] = (char)('0' + octet / 100);
		if (octet >= 10) buffer[length++] = (char)('0' + octet / 10 % 10);
		buffer[length++] = (char)('0' + octet % 10);
		if (i) buffer[length++] = '.';
	}
	ZVAL_STRINGL(out, buffer, length);
}

/* Same text as glibc inet_ntop(AF_INET6): lowercase groups without leading
 * zeros, the first longest run of two or more zero groups shown as "::", and
 * the last 32 bits dotted for ::ffff:a.b.c.d and for six zero groups followed
 * by a nonzero group (::a.b.c.d). */
static void ch_read_ipv6(zval *out, const unsigned char *bytes)
{
	static const char hex[] = "0123456789abcdef";
	unsigned words[8];
	int best_base = -1, best_len = 0, run_base = -1, run_len = 0;
	for (int i = 0; i < 8; ++i) {
		words[i] = (unsigned)bytes[2 * i] << 8 | bytes[2 * i + 1];
		if (words[i] == 0) {
			if (run_base < 0) run_base = i;
			if (++run_len > best_len) { best_base = run_base; best_len = run_len; }
		} else {
			run_base = -1;
			run_len = 0;
		}
	}
	if (best_len < 2) best_base = -1;
	char buffer[39]; /* eight four-digit groups and seven colons */
	size_t length = 0;
	for (int i = 0; i < 8; ++i) {
		if (best_base >= 0 && i >= best_base && i < best_base + best_len) {
			if (i == best_base) buffer[length++] = ':';
			continue;
		}
		if (i) buffer[length++] = ':';
		if (i == 6 && best_base == 0 && (best_len == 6 || (best_len == 5 && words[5] == 0xffff))) {
			for (int j = 12; j < 16; ++j) {
				unsigned octet = bytes[j];
				if (octet >= 100) buffer[length++] = (char)('0' + octet / 100);
				if (octet >= 10) buffer[length++] = (char)('0' + octet / 10 % 10);
				buffer[length++] = (char)('0' + octet % 10);
				if (j < 15) buffer[length++] = '.';
			}
			ZVAL_STRINGL(out, buffer, length);
			return;
		}
		unsigned word = words[i];
		if (word >= 0x1000) buffer[length++] = hex[word >> 12];
		if (word >= 0x100) buffer[length++] = hex[(word >> 8) & 15];
		if (word >= 0x10) buffer[length++] = hex[(word >> 4) & 15];
		buffer[length++] = hex[word & 15];
	}
	if (best_base >= 0 && best_base + best_len == 8) buffer[length++] = ':';
	ZVAL_STRINGL(out, buffer, length);
}

/* Slot for one of the column's count strings, or NULL when they are not shared.
 * Shared strings end up scattered between the rows, so with many of them the
 * cache misses cost more than the copies: on a Xeon, 4,000 strings broke even
 * and 8,000 were about a third slower. */
static zend_string **ch_read_cache_slot(ch_read_cache *cache, const chc_column *column,
	size_t count, size_t index)
{
	if (count > CH_READ_MAX_SHARED || count > column->n_rows / 2) return NULL;
	/* Array elements repeat the last column, and rows visit columns in order,
	 * so the search from the last hit normally ends at its first or second step. */
	size_t at = cache->last;
	for (size_t i = 0; i < cache->count; ++i) {
		if (cache->entries[at].column == column) {
			cache->last = at;
			return &cache->entries[at].strings[index];
		}
		if (++at == cache->count) at = 0;
	}
	if (cache->count == cache->capacity) {
		size_t capacity = cache->capacity ? cache->capacity * 2 : 4;
		cache->entries = safe_erealloc(cache->entries, capacity, sizeof(*cache->entries), 0);
		cache->capacity = capacity;
	}
	ch_read_cache_entry *entry = &cache->entries[cache->count];
	entry->column = column;
	entry->count = count;
	entry->strings = ecalloc(count, sizeof(*entry->strings));
	cache->last = cache->count++;
	return &entry->strings[index];
}

void ch_read_cache_clear(ch_read_cache *cache)
{
	for (size_t i = 0; i < cache->count; ++i) {
		ch_read_cache_entry *entry = &cache->entries[i];
		for (size_t j = 0; j < entry->count; ++j) {
			if (entry->strings[j]) zend_string_release(entry->strings[j]);
		}
		efree(entry->strings);
	}
	if (cache->entries) efree(cache->entries);
	memset(cache, 0, sizeof(*cache));
}

static int ch_read_scalar(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, ch_read_cache *cache)
{
	const unsigned char *bytes;
	size_t width = chc_type_elem_size(type);
	if (ch_read_fixed(column, row, width, &bytes) == FAILURE) return FAILURE;
	switch (chc_type_kind(type)) {
	case CHC_INT8: case CHC_INT16: case CHC_INT32: case CHC_INT64:
		ch_read_signed(out, ch_read_i64(bytes, width));
		break;
	case CHC_UINT8: case CHC_UINT16: case CHC_UINT32: case CHC_UINT64:
		ch_read_unsigned(out, ch_read_le(bytes, width));
		break;
	case CHC_FLOAT32:
		ZVAL_DOUBLE(out, ch_read_float32(bytes));
		break;
	case CHC_FLOAT64:
		ZVAL_DOUBLE(out, ch_read_float64(bytes));
		break;
	case CHC_BOOL:
		ZVAL_BOOL(out, bytes[0] != 0);
		break;
	case CHC_INT128: case CHC_UINT128: {
		ch_uint128 value;
		ch_u128_load_le(&value, bytes);
		bool negative = chc_type_kind(type) == CHC_INT128 && (value.hi >> 63);
		char buffer[41];
		size_t sign = negative ? 1 : 0;
		if (negative) { buffer[0] = '-'; value = ch_u128_negate(value); }
		size_t length = sign + ch_u128_format(value, buffer + sign);
		ZVAL_STRINGL(out, buffer, length);
		break;
	}
	case CHC_DECIMAL32: case CHC_DECIMAL64: case CHC_DECIMAL128:
		return ch_read_decimal(out, type, bytes);
	case CHC_DATE: case CHC_DATE32: case CHC_DATETIME: case CHC_DATETIME64: case CHC_TIME: case CHC_TIME64:
		return ch_read_temporal(out, type, bytes, flags);
	case CHC_UUID:
		ch_read_uuid(out, bytes, flags);
		break;
	case CHC_IPV4:
		ch_read_ipv4(out, bytes);
		break;
	case CHC_IPV6:
		ch_read_ipv6(out, bytes);
		break;
	case CHC_ENUM8: case CHC_ENUM16: {
		size_t index = chc_type_enum_find(type, ch_read_i64(bytes, width));
		if (index == SIZE_MAX) return ch_read_error("Invalid Enum value");
		zend_string **slot = cache ? ch_read_cache_slot(cache, column, chc_type_enum_count(type), index) : NULL;
		if (slot && *slot) { ZVAL_STR_COPY(out, *slot); return SUCCESS; }
		const char *name;
		size_t length;
		chc_type_enum_at(type, index, &name, &length, NULL);
		ZVAL_STRINGL(out, name, length);
		if (slot) *slot = zend_string_copy(Z_STR_P(out));
		return SUCCESS;
	}
	default:
		return ch_read_type_error("convertToZval: unsupported type code: ", type);
	}
	return SUCCESS;
}

static size_t ch_read_table_bytes(size_t count, bool packed)
{
	size_t size = HT_MIN_SIZE;
	while (size < count) size <<= 1;
#if PHP_VERSION_ID >= 80200
	if (packed) return size * sizeof(zval);
#endif
	return size * sizeof(Bucket) + (packed ? 2 : size * 2) * sizeof(uint32_t);
}

/* The server picks count. Zend allocates the table it sizes unconditionally,
 * and with a hard memory limit one oversized request ends the process, so a
 * large table is first checked against memory_limit like a native buffer. */
static int ch_read_array_init(zval *out, size_t count, bool packed, const char *what)
{
	if (count >= (size_t)HT_MAX_SIZE) {
		if (!EG(exception)) zend_throw_exception_ex(clickhouse_exception_ce, 0,
			"%s: element count exceeds the PHP array limit", what);
		return FAILURE;
	}
	size_t bytes = ch_read_table_bytes(count, packed);
	if (bytes > ZEND_MM_MAX_LARGE_SIZE && !ch_native_reserve(bytes)) {
		if (!EG(exception)) zend_throw_exception_ex(clickhouse_exception_ce, 0,
			"%s: %zu elements exceed memory_limit", what, count);
		return FAILURE;
	}
	array_init_size(out, (uint32_t)count);
	return SUCCESS;
}

/* Conversion runs without returning to the VM, which raises a deferred
 * memory_limit error; stop a large cell before it reaches the hard limit. */
static int ch_read_check_oom(void)
{
	return ch_zend_oom() ? ch_read_error("memory_limit exhausted during conversion") : SUCCESS;
}

static int ch_read_array_range(const chc_column *column, size_t row, size_t *begin, size_t *end)
{
	if (column->layout != CHC_COL_ARRAY || row >= column->n_rows ||
		!column->array.offsets || !column->array.values) {
		return ch_read_error("Array read: row is outside the column data");
	}
	uint64_t first = row ? column->array.offsets[row - 1] : 0;
	uint64_t last = column->array.offsets[row];
	if (last < first || last > column->array.values->n_rows) {
		return ch_read_error("Array read: element offsets are out of range");
	}
	*begin = (size_t)first;
	*end = (size_t)last;
	return SUCCESS;
}

static zend_always_inline int ch_read_plan_cell(zval *out, const ch_read_plan *plan, size_t row)
{
	ZVAL_UNDEF(out);
	/* Do not start another cell after a deferred memory_limit error. */
	if (EG(exception) || ch_zend_oom()) return FAILURE;
	if (plan->null_map && plan->null_map[row]) { ZVAL_NULL(out); return SUCCESS; }
	if (plan->kind == CHC_STRING) {
		const char *bytes;
		size_t length;
		if (ch_read_string_view(plan->values, row, &bytes, &length) == FAILURE) return FAILURE;
		ZVAL_STRINGL(out, bytes, length);
		return SUCCESS;
	}
	const unsigned char *data = (const unsigned char *)plan->values->fixed.data;
	switch (plan->kind) {
	case CHC_INT8: ZVAL_LONG(out, (zend_long)ch_read_i64(data + row, 1)); break;
	case CHC_INT16: ZVAL_LONG(out, (zend_long)ch_read_i64(data + row * 2, 2)); break;
	case CHC_INT32: ZVAL_LONG(out, (zend_long)ch_read_i64(data + row * 4, 4)); break;
	case CHC_INT64: ch_read_signed(out, ch_read_i64(data + row * 8, 8)); break;
	case CHC_UINT8: ZVAL_LONG(out, data[row]); break;
	case CHC_UINT16: ZVAL_LONG(out, (zend_long)ch_read_le(data + row * 2, 2)); break;
	case CHC_UINT32: ch_read_unsigned(out, ch_read_le(data + row * 4, 4)); break;
	case CHC_UINT64: ch_read_unsigned(out, ch_read_le(data + row * 8, 8)); break;
	case CHC_FLOAT32: ZVAL_DOUBLE(out, ch_read_float32(data + row * 4)); break;
	case CHC_FLOAT64: ZVAL_DOUBLE(out, ch_read_float64(data + row * 8)); break;
	default:
		if (plan->kind == CHC_DATE) ch_read_signed(out, (int64_t)ch_read_le(data + row * 2, 2) * 86400);
		else if (plan->kind == CHC_DATE32) ch_read_signed(out, ch_read_i64(data + row * 4, 4) * 86400);
		else ZVAL_BOOL(out, data[row] != 0);
		break;
	}
	return SUCCESS;
}

/* Plan for the elements of a container, which are all below rows. With
 * CHC_VOID they are read by ch_read_value_context(), as are elements that the
 * nesting limit might refuse. */
static void ch_read_elements_init(ch_read_plan *plan, const chc_type *type, const chc_column *column,
	size_t rows, zend_long flags, unsigned depth)
{
	ch_read_plan_init(plan, type, column, rows, flags);
	if (depth + (plan->null_map ? 1 : 0) >= CH_READ_MAX_DEPTH) plan->kind = CHC_VOID;
}

static zend_always_inline int ch_read_element(zval *out, const ch_read_plan *plan, size_t row,
	zend_long flags, unsigned depth, ch_read_cache *cache)
{
	if (plan->kind != CHC_VOID) return ch_read_plan_cell(out, plan, row);
	return ch_read_value_context(out, plan->type, plan->column, row, flags, depth, true, cache);
}

static int ch_read_array(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, unsigned depth, ch_read_cache *cache)
{
	size_t begin, end;
	if (ch_read_array_range(column, row, &begin, &end) == FAILURE) return FAILURE;
	if (ch_read_array_init(out, end - begin, true, "Array read") == FAILURE) return FAILURE;
	if (begin == end) return SUCCESS;
	flags &= SC_FETCH_VALUE_FLAGS;
	ch_read_plan plan;
	ch_read_elements_init(&plan, chc_type_child(type, 0), column->array.values, end, flags, depth + 1);
	int status = SUCCESS;
	zend_hash_real_init_packed(Z_ARRVAL_P(out));
	ZEND_HASH_FILL_PACKED(Z_ARRVAL_P(out)) {
		for (size_t i = begin; i < end; ++i) {
			zval value;
			status = ch_read_check_oom();
			if (status == SUCCESS) status = ch_read_element(&value, &plan, i, flags, depth + 1, cache);
			if (status == FAILURE) break;
			ZEND_HASH_FILL_ADD(&value);
		}
	} ZEND_HASH_FILL_END();
	return status;
}

static int ch_read_tuple(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, unsigned depth, bool sliced, ch_read_cache *cache)
{
	size_t arity = chc_type_n_children(type);
	if (column->layout != CHC_COL_TUPLE || column->tuple.arity != arity ||
		(arity && !column->tuple.children)) return ch_read_error("Tuple read: column type mismatch");
	if (ch_read_array_init(out, arity, true, "Tuple read") == FAILURE) return FAILURE;
	for (size_t i = 0; i < arity; ++i) {
		zval value;
		if (ch_read_value_context(&value, chc_type_child(type, i), column->tuple.children[i], row,
			flags & SC_FETCH_VALUE_FLAGS, depth + 1, sliced, cache) == FAILURE) return FAILURE;
		add_next_index_zval(out, &value);
	}
	return SUCCESS;
}

static int ch_read_lc(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, bool sliced, ch_read_cache *cache)
{
	const chc_type *inner = chc_type_child(type, 0);
	bool nullable = chc_type_kind(inner) == CHC_NULLABLE;
	if (nullable) inner = chc_type_child(inner, 0);
	if (chc_type_kind(inner) != CHC_STRING && chc_type_kind(inner) != CHC_FIXED_STRING) {
		return ch_read_error("LowCardinality read only supports String / FixedString");
	}
	if (column->layout != CHC_COL_LOW_CARDINALITY || !column->lc.keys || !column->lc.dict) {
		return ch_read_error("LowCardinality column downcast failed");
	}
	uint64_t key = 0;
	const unsigned char *keys = column->lc.keys;
	switch (column->lc.key_size) {
	case 1: key = keys[row]; break;
	case 2: { uint16_t value; memcpy(&value, keys + row * 2, 2); key = value; break; }
	case 4: { uint32_t value; memcpy(&value, keys + row * 4, 4); key = value; break; }
	case 8: memcpy(&key, keys + row * 8, 8); break;
	default: return ch_read_error("LowCardinality read: invalid key size");
	}
	const chc_column *dictionary = column->lc.dict;
	if (key >= dictionary->n_rows) return ch_read_error("LowCardinality read: dictionary index is out of range");
	if (nullable && key == 0) { ZVAL_NULL(out); return SUCCESS; }
	if (nullable && dictionary->layout == CHC_COL_NULLABLE) dictionary = dictionary->nullable.inner;
	if (!dictionary) return ch_read_error("LowCardinality read: missing dictionary");
	/* The previous client's slice dictionary mapped its empty String default
	 * to the nullable sentinel; top-level and FixedString values are distinct. */
	if (sliced && nullable && chc_type_kind(inner) == CHC_STRING) {
		const char *bytes;
		size_t length;
		if (ch_read_string_view(dictionary, (size_t)key, &bytes, &length) == FAILURE) return FAILURE;
		if (!length) { ZVAL_NULL(out); return SUCCESS; }
	}
	zend_string **slot = cache ? ch_read_cache_slot(cache, column, column->lc.dict->n_rows, (size_t)key) : NULL;
	if (slot && *slot) { ZVAL_STR_COPY(out, *slot); return SUCCESS; }
	if (ch_read_string(out, inner, dictionary, (size_t)key, flags) == FAILURE) return FAILURE;
	if (slot) *slot = zend_string_copy(Z_STR_P(out));
	return SUCCESS;
}

static bool ch_read_map_scalar(chc_kind kind)
{
	switch (kind) {
	case CHC_STRING: case CHC_INT8: case CHC_INT16: case CHC_INT32: case CHC_INT64:
	case CHC_UINT8: case CHC_UINT16: case CHC_UINT32: case CHC_UINT64:
	case CHC_FLOAT32: case CHC_FLOAT64: case CHC_UUID:
		return true;
	default:
		return false;
	}
}

static zval *ch_read_map_add(HashTable *table, zval *key, zval *value)
{
	if (Z_TYPE_P(key) == IS_LONG) return zend_hash_index_add(table, (zend_ulong)Z_LVAL_P(key), value);
	char buffer[64];
	const char *bytes;
	size_t length;
	if (Z_TYPE_P(key) == IS_DOUBLE) {
		php_gcvt(Z_DVAL_P(key), 17, '.', 'e', buffer);
		bytes = buffer;
		length = strlen(buffer);
	} else {
		bytes = Z_STRVAL_P(key);
		length = Z_STRLEN_P(key);
	}
	zend_ulong index;
	if (ZEND_HANDLE_NUMERIC_STR(bytes, length, index)) return zend_hash_index_add(table, index, value);
	/* Allocate the key before the insert counts its bucket: a memory_limit
	 * fatal error inside zend_hash_str_add() leaves that bucket unset. */
	if (Z_TYPE_P(key) == IS_STRING) return zend_hash_add(table, Z_STR_P(key), value);
	zend_string *owned = zend_string_init(bytes, length, 0);
	zval *added = zend_hash_add(table, owned, value);
	zend_string_release(owned);
	return added;
}

static int ch_read_map(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, unsigned depth, ch_read_cache *cache)
{
	size_t begin, end;
	if (ch_read_array_range(column, row, &begin, &end) == FAILURE) return FAILURE;
	const chc_column *tuple = column->array.values;
	if (tuple->layout != CHC_COL_TUPLE || tuple->tuple.arity != 2 || !tuple->tuple.children ||
		!tuple->tuple.children[0] || !tuple->tuple.children[1]) return ch_read_error("Map read: inner tuple type mismatch");
	const chc_column *keys = tuple->tuple.children[0], *values = tuple->tuple.children[1];
	if (keys->n_rows != values->n_rows || end > keys->n_rows) return ch_read_error("Map column key/value size mismatch");
	const chc_type *key_type = chc_type_child(type, 0), *value_type = chc_type_child(type, 1);
	if (!(flags & SC_FETCH_MAP_AS_PAIRS)) {
		if (!ch_read_map_scalar(chc_type_kind(key_type))) return ch_read_type_error("Map read: unsupported key type ", key_type);
		if (!ch_read_map_scalar(chc_type_kind(value_type))) return ch_read_type_error("Map read: unsupported value type ", value_type);
	}
	if (ch_read_array_init(out, end - begin, (flags & SC_FETCH_MAP_AS_PAIRS) != 0, "Map read") == FAILURE) return FAILURE;
	if (begin == end) return SUCCESS;
	flags &= SC_FETCH_VALUE_FLAGS;
	unsigned child_depth = (flags & SC_FETCH_MAP_AS_PAIRS) ? depth + 1 : depth;
	ch_read_plan key_plan, value_plan;
	ch_read_elements_init(&key_plan, key_type, keys, end, flags, child_depth);
	ch_read_elements_init(&value_plan, value_type, values, end, flags, child_depth);
	for (size_t i = begin; i < end; ++i) {
		zval key, value;
		if (ch_read_check_oom() == FAILURE) return FAILURE;
		if (ch_read_element(&key, &key_plan, i, flags, child_depth, cache) == FAILURE) return FAILURE;
		if (ch_read_element(&value, &value_plan, i, flags, child_depth, cache) == FAILURE) {
			zval_ptr_dtor(&key);
			return FAILURE;
		}
		if (flags & SC_FETCH_MAP_AS_PAIRS) {
			zval pair;
			array_init_size(&pair, 2);
			add_next_index_zval(&pair, &key);
			add_next_index_zval(&pair, &value);
			add_next_index_zval(out, &pair);
		} else {
			zval *inserted = ch_read_map_add(Z_ARRVAL_P(out), &key, &value);
			zval_ptr_dtor(&key);
			if (!inserted) {
				zval_ptr_dtor(&value);
				return ch_read_error("Map decoding would collapse two entries onto the same PHP array key; pass ClickHouse::MAP_AS_PAIRS for an ordered lossless result");
			}
		}
	}
	return SUCCESS;
}

/* Geometry aliases contribute one level to the existing conversion limit. */
static int ch_read_geo(zval *out, const chc_column *column, size_t row, unsigned arrays)
{
	if (arrays) {
		size_t begin, end;
		if (ch_read_array_range(column, row, &begin, &end) == FAILURE) return FAILURE;
		if (ch_read_array_init(out, end - begin, true, "Geometry read") == FAILURE) return FAILURE;
		for (size_t i = begin; i < end; ++i) {
			zval value;
			if (ch_read_check_oom() == FAILURE) return FAILURE;
			ZVAL_UNDEF(&value);
			if (ch_read_geo(&value, column->array.values, i, arrays - 1) == FAILURE) {
				if (!Z_ISUNDEF(value)) zval_ptr_dtor(&value);
				return FAILURE;
			}
			add_next_index_zval(out, &value);
		}
		return SUCCESS;
	}
	if (column->layout != CHC_COL_TUPLE || column->tuple.arity != 2 || !column->tuple.children) {
		return ch_read_error("Point column downcast failed");
	}
	array_init_size(out, 2);
	for (size_t i = 0; i < 2; ++i) {
		const unsigned char *bytes;
		if (!column->tuple.children[i]) return ch_read_error("Point column downcast failed");
		if (ch_read_fixed(column->tuple.children[i], row, 8, &bytes) == FAILURE) return FAILURE;
		uint64_t bits = ch_read_le(bytes, 8);
		double value;
		memcpy(&value, &bits, sizeof(value));
		add_next_index_double(out, value);
	}
	return SUCCESS;
}

static int ch_read_dispatch(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, unsigned depth, bool sliced, ch_read_cache *cache)
{
	while (type && chc_type_kind(type) == CHC_SIMPLE_AGGREGATE_FUNCTION) type = chc_type_child(type, 0);
	if (!type || !column || row >= column->n_rows) return ch_read_error("Column read: row or type is outside the column data");
	if (depth >= CH_READ_MAX_DEPTH) return ch_read_error("ClickHouse column nested-type depth exceeds limit");
	switch (chc_type_kind(type)) {
	case CHC_STRING: case CHC_FIXED_STRING:
		return ch_read_string(out, type, column, row, flags);
	case CHC_JSON:
		return ch_read_json(out, column, row, flags);
	case CHC_NULLABLE:
		if (column->layout != CHC_COL_NULLABLE || !column->nullable.null_map) return ch_read_error("Nullable read: column type mismatch");
		if (column->nullable.null_map[row]) { ZVAL_NULL(out); return SUCCESS; }
		return ch_read_value_context(out, chc_type_child(type, 0), column->nullable.inner, row, flags, depth + 1, sliced, cache);
	case CHC_ARRAY:
		return ch_read_array(out, type, column, row, flags, depth, cache);
	case CHC_TUPLE:
		return ch_read_tuple(out, type, column, row, flags, depth, sliced, cache);
	case CHC_LOW_CARDINALITY:
		return ch_read_lc(out, type, column, row, flags, sliced, cache);
	case CHC_MAP:
		return ch_read_map(out, type, column, row, flags, depth, cache);
	case CHC_POINT:
		return ch_read_geo(out, column, row, 0);
	case CHC_RING:
		return ch_read_geo(out, column, row, 1);
	case CHC_POLYGON:
		return ch_read_geo(out, column, row, 2);
	case CHC_MULTI_POLYGON:
		return ch_read_geo(out, column, row, 3);
	case CHC_NOTHING: case CHC_VOID:
		return ch_read_error("can't support Void");
	case CHC_INT8: case CHC_INT16: case CHC_INT32: case CHC_INT64: case CHC_INT128:
	case CHC_UINT8: case CHC_UINT16: case CHC_UINT32: case CHC_UINT64: case CHC_UINT128:
	case CHC_FLOAT32: case CHC_FLOAT64: case CHC_BOOL:
	case CHC_DATE: case CHC_DATE32: case CHC_DATETIME: case CHC_DATETIME64: case CHC_TIME: case CHC_TIME64:
	case CHC_DECIMAL32: case CHC_DECIMAL64: case CHC_DECIMAL128:
	case CHC_UUID: case CHC_IPV4: case CHC_IPV6: case CHC_ENUM8: case CHC_ENUM16:
		return ch_read_scalar(out, type, column, row, flags, cache);
	default:
		return ch_read_type_error("convertToZval: unsupported type code: ", type);
	}
}

static int ch_read_value_context(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, unsigned depth, bool sliced, ch_read_cache *cache)
{
	ZVAL_UNDEF(out);
	/* Do not start another cell after a deferred memory_limit error. */
	if (EG(exception) || ch_zend_oom()) return FAILURE;
	int result = ch_read_dispatch(out, type, column, row, flags, depth, sliced, cache);
	if (result == FAILURE && !Z_ISUNDEF_P(out)) {
		zval_ptr_dtor(out);
		ZVAL_UNDEF(out);
	}
	return result;
}

int ch_read_value(zval *out, const chc_type *type, const chc_column *column,
	size_t row, zend_long flags, unsigned depth, ch_read_cache *cache)
{
	return ch_read_value_context(out, type, column, row, flags, depth, false, cache);
}

static size_t ch_read_plan_width(chc_kind kind)
{
	switch (kind) {
	case CHC_INT8: case CHC_UINT8: case CHC_BOOL: return 1;
	case CHC_INT16: case CHC_UINT16: return 2;
	case CHC_INT32: case CHC_UINT32: case CHC_FLOAT32: return 4;
	case CHC_INT64: case CHC_UINT64: case CHC_FLOAT64: return 8;
	default: return 0;
	}
}

void ch_read_plan_init(ch_read_plan *plan, const chc_type *type, const chc_column *column,
	size_t rows, zend_long flags)
{
	plan->type = type;
	plan->column = column;
	plan->kind = CHC_VOID;
	plan->null_map = NULL;
	while (type && chc_type_kind(type) == CHC_SIMPLE_AGGREGATE_FUNCTION) type = chc_type_child(type, 0);
	if (!type || !column || column->n_rows < rows) return;
	if (chc_type_kind(type) == CHC_NULLABLE) {
		if (column->layout != CHC_COL_NULLABLE || !column->nullable.null_map) return;
		plan->null_map = column->nullable.null_map;
		column = column->nullable.inner;
		type = chc_type_child(type, 0);
		if (!type || !column || column->n_rows < rows) return;
	}
	plan->values = column;
	chc_kind kind = chc_type_kind(type);
	if (kind == CHC_STRING) {
		if (column->layout == CHC_COL_STRING) plan->kind = kind;
		return;
	}
	size_t width = ch_read_plan_width(kind);
	/* Raw temporal values need no calendar/scale conversion except dates,
	 * whose stored days become signed epoch seconds. Keep formatted values
	 * and invalid fractional precision on the scalar path. */
	if (!width && !(flags & SC_FETCH_DATE_AS_STRINGS)) {
		switch (kind) {
		case CHC_DATE: width = 2; break;
		case CHC_DATE32: width = 4; break;
		case CHC_DATETIME: kind = CHC_UINT32; width = 4; break;
		case CHC_TIME: kind = CHC_INT32; width = 4; break;
		case CHC_DATETIME64: case CHC_TIME64: {
			int precision = chc_type_datetime64_scale(type);
			if (precision < 0 || precision > 9) return;
			kind = CHC_INT64; width = 8;
			break;
		}
		default: break;
		}
	}
	if (width && column->layout == CHC_COL_FIXED && column->fixed.elem_size == width &&
		column->fixed.data && rows <= SIZE_MAX / width) plan->kind = kind;
}

int ch_read_planned(zval *out, const ch_read_plan *plan, size_t row)
{
	return ch_read_plan_cell(out, plan, row);
}
