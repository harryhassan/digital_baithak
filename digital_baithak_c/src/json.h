#ifndef DB_JSON_H
#define DB_JSON_H
#include <stddef.h>
#include <stdint.h>
int db_json_string(const char *, size_t, const char *, char *, size_t);
int db_json_uint(const char *, size_t, const char *, uint64_t *);
int db_json_array_item(const char *, size_t, const char *, size_t *, const char **, size_t *);
size_t db_json_quote(const char *, char *, size_t);
#endif
