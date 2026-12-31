#ifndef PHP_CLICKHOUSE_TYPES_H
#define PHP_CLICKHOUSE_TYPES_H

#include "php_clickhouse.h"
#include "Zend/zend_exceptions.h"
#include "ch_protocol.h"

extern zend_class_entry *clickhouse_exception_ce;
extern const chc_alloc ch_php_allocator;

/* True while PHP defers, raises, or has raised a memory_limit error. */
static inline bool ch_zend_oom(void)
{
#ifdef ZEND_HAS_OOM
	return ZEND_HAS_OOM();
#else
	return false;
#endif
}

typedef struct ch_owned_column ch_owned_column;

/* Writer failures distinguish new validation errors from user exceptions. */
#define CH_TYPE_LOCAL_ERROR (-2)
#define CH_TYPE_JSON_CALLBACK_ERROR (-3)

/* Strings of the LowCardinality dictionaries and Enum names in one block, so
 * its cells can share them. Zero-initialize, and clear before the block goes. */
typedef struct {
	const chc_column *column;
	zend_string **strings;
	size_t count;
} ch_read_cache_entry;

typedef struct {
	ch_read_cache_entry *entries;
	size_t count, capacity, last;
} ch_read_cache;

void ch_read_cache_clear(ch_read_cache *cache);

/* Output is one PHP value; callers own row/result shaping. The cache is
 * optional, and one cache serves one block read with one set of flags. */
int ch_read_value(zval *out, const chc_type *type, const chc_column *column,
                 size_t row, zend_long flags, unsigned depth, ch_read_cache *cache);

/* One column of a block. Plain numbers and strings are resolved once here, so
 * their cells skip the type dispatch of ch_read_value(). */
typedef struct {
	const chc_type *type;
	const chc_column *column;
	chc_kind kind;                /* CHC_VOID: only ch_read_value() reads this column */
	const uint8_t *null_map;      /* NULL unless the column is Nullable */
	const chc_column *values;
} ch_read_plan;

void ch_read_plan_init(ch_read_plan *plan, const chc_type *type, const chc_column *column,
                       size_t rows, zend_long flags);
/* For a row below the planned count, and a kind other than CHC_VOID. */
int ch_read_planned(zval *out, const ch_read_plan *plan, size_t row);

/* The returned tree owns data and its normalized outgoing type. Returns SUCCESS,
 * CH_TYPE_LOCAL_ERROR, FAILURE for Stringable, or CH_TYPE_JSON_CALLBACK_ERROR. */
int ch_build_column(ch_owned_column **out, const chc_type *type, HashTable *values);

/* Where the cells of insert rows are, when every row has the same layout. The
 * caller holds the rows, so that a cell's __toString() cannot change them. */
typedef struct {
	zval **cells;
	size_t *fields;
	size_t stride;
} ch_row_list;

/* False, with nothing to free, when some row needs ch_extract_row_cell(). */
bool ch_list_rows(ch_row_list *list, HashTable *rows, zend_string *const *names, size_t count);
void ch_row_list_free(ch_row_list *list);
/* Whether ch_build_listed_column() takes the type; the result is as ch_build_column()'s. */
bool ch_listed_type(const chc_type *type);
int ch_build_listed_column(ch_owned_column **out, const chc_type *type, const ch_row_list *list, size_t rows, size_t index);
const chc_column *ch_owned_column_data(const ch_owned_column *column);
const chc_type *ch_owned_column_type(const ch_owned_column *column);
void ch_owned_column_free(ch_owned_column *column);

int ch_validate_type_name(const char *name, size_t length, const char *context);
/* Empty Tuple nodes throw the legacy factory error; other unsupported types do not. */
bool ch_insert_type_supported(const chc_type *type);
zval *ch_extract_row_cell(zval *row, size_t column_index,
                         zend_string *const *column_names, size_t columns_count);

#endif
