#ifndef DB_SHA256_H
#define DB_SHA256_H
#include <stddef.h>
#include <stdint.h>
int db_sha256(const uint8_t *data, size_t size, uint8_t digest[32]);
int db_sha256_file(const char *path, char hex[65]);
void db_digest_hex(const uint8_t digest[32], char hex[65]);
#endif
