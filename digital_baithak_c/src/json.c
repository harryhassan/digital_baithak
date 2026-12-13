#include "json.h"
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static const char *ws(const char *p, const char *end) {
    while (p < end && isspace((unsigned char)*p))
        p++;
    return p;
}
static const char *strend(const char *p, const char *end) {
    if (p >= end || *p != '"')
        return NULL;
    for (p++; p < end; p++) {
        if (*p == '\\') {
            if (++p >= end)
                return NULL;
        } else if (*p == '"')
            return p + 1;
    }
    return NULL;
}
static const char *valend(const char *p, const char *end) {
    p = ws(p, end);
    if (p >= end)
        return NULL;
    if (*p == '"')
        return strend(p, end);
    if (*p == '{' || *p == '[') {
        char close = *p == '{' ? '}' : ']';
        int depth = 0, in_string = 0, escape = 0;
        for (; p < end; p++) {
            char c = *p;
            if (in_string) {
                if (escape)
                    escape = 0;
                else if (c == '\\')
                    escape = 1;
                else if (c == '"')
                    in_string = 0;
            } else if (c == '"')
                in_string = 1;
            else if (c == '{' || c == '[')
                depth++;
            else if (c == '}' || c == ']') {
                if (--depth == 0) {
                    (void)close;
                    return p + 1;
                }
            }
        }
        return NULL;
    }
    while (p < end && *p != ',' && *p != ']' && *p != '}' && !isspace((unsigned char)*p))
        p++;
    return p;
}
static int find_value(const char *j, size_t n, const char *key, const char **start,
                      const char **end) {
    const char *p = ws(j, j + n), *limit = j + n;
    if (p >= limit || *p != '{')
        return 0;
    p++;
    while ((p = ws(p, limit)) < limit && *p != '}') {
        const char *k = p;
        const char *ke = strend(k, limit);
        if (!ke)
            return 0;
        p = ws(ke, limit);
        if (p >= limit || *p != ':')
            return 0;
        p = ws(p + 1, limit);
        const char *ve = valend(p, limit);
        if (!ve)
            return 0;
        if ((size_t)(ke - k - 2) == strlen(key) && !memcmp(k + 1, key, strlen(key))) {
            *start = p;
            *end = ve;
            return 1;
        }
        p = ws(ve, limit);
        if (p < limit && *p == ',')
            p++;
        else
            break;
    }
    return 0;
}
static int decode_string(const char *s, const char *e, char *out, size_t cap) {
    size_t n = 0;
    if (!s || !e || *s != '"' || e <= s + 1 || e[-1] != '"' || cap == 0)
        return 0;
    for (s++; s < e - 1; s++) {
        unsigned char c = (unsigned char)*s;
        if (c == '\\') {
            if (++s >= e - 1)
                return 0;
            switch (*s) {
            case '"':
            case '\\':
            case '/':
                c = (unsigned char)*s;
                break;
            case 'n':
                c = '\n';
                break;
            case 'r':
                c = '\r';
                break;
            case 't':
                c = '\t';
                break;
            default:
                return 0;
            }
        }
        if (n + 1 >= cap)
            return 0;
        out[n++] = (char)c;
    }
    out[n] = 0;
    return 1;
}
int db_json_string(const char *j, size_t n, const char *k, char *out, size_t cap) {
    const char *s, *e;
    return find_value(j, n, k, &s, &e) && decode_string(s, e, out, cap);
}
int db_json_uint(const char *j, size_t n, const char *k, uint64_t *out) {
    const char *s, *e;
    char b[32], *tail;
    unsigned long long v;
    if (!find_value(j, n, k, &s, &e) || e <= s || (size_t)(e - s) >= sizeof(b))
        return 0;
    memcpy(b, s, (size_t)(e - s));
    b[e - s] = 0;
    if (b[0] == '-' || b[0] == '+' || !isdigit((unsigned char)b[0]))
        return 0;
    v = strtoull(b, &tail, 10);
    if (*tail)
        return 0;
    *out = (uint64_t)v;
    return 1;
}
int db_json_array_item(const char *j, size_t n, const char *k, size_t *cursor, const char **item,
                       size_t *item_size) {
    const char *s, *limit = j + n, *p, *v, *ve;
    char key[128];
    int z;
    if (*cursor == 0) {
        z = snprintf(key, sizeof(key), "\"%s\"", k);
        if (z < 0 || (size_t)z >= sizeof(key))
            return 0;
        s = j;
        while (s + z < limit && memcmp(s, key, (size_t)z))
            s++;
        if (s + z >= limit)
            return 0;
        p = ws(s + z, limit);
        if (p >= limit || *p != ':')
            return 0;
        p = ws(p + 1, limit);
        if (p >= limit || *p != '[')
            return 0;
        *cursor = (size_t)(p + 1 - j);
    }
    p = ws(j + *cursor, limit);
    if (p >= limit || *p == ']')
        return 0;
    v = p;
    ve = valend(v, limit);
    if (!ve)
        return 0;
    *item = v;
    *item_size = (size_t)(ve - v);
    p = ws(ve, limit);
    if (p < limit && *p == ',')
        p++;
    *cursor = (size_t)(p - j);
    return 1;
}
size_t db_json_quote(const char *s, char *out, size_t cap) {
    size_t n = 0;
    if (cap < 3)
        return 0;
    out[n++] = '"';
    for (; *s; s++) {
        unsigned char c = (unsigned char)*s;
        if (c == '"' || c == '\\') {
            if (n + 2 >= cap)
                return 0;
            out[n++] = '\\';
            out[n++] = (char)c;
        } else if (c == '\n' || c == '\r' || c == '\t') {
            if (n + 2 >= cap)
                return 0;
            out[n++] = '\\';
            out[n++] = c == '\n' ? 'n' : c == '\r' ? 'r' : 't';
        } else if (c >= 32) {
            if (n + 2 >= cap)
                return 0;
            out[n++] = (char)c;
        } else
            return 0;
    }
    out[n++] = '"';
    out[n] = 0;
    return n;
}
