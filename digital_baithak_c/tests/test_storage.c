#include "../src/db.h"
#include "../src/sha256.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
int main(void) {
    char dir[MAX_PATH], source[MAX_PATH], target[MAX_PATH];
    uint8_t content[70000];
    DbManifest m;
    DbChunk *c = NULL;
    size_t n = 0, i;
    FILE *f;
    assert(GetTempPathA(sizeof(dir), dir));
    snprintf(source, sizeof(source), "%sdb-source-%08lX.bin", dir, (unsigned long)GetTickCount());
    snprintf(target, sizeof(target), "%sdb-target-%08lX.bin", dir, (unsigned long)GetTickCount());
    for (i = 0; i < sizeof(content); i++)
        content[i] = (uint8_t)(i * 31u);
    f = fopen(source, "wb");
    assert(f);
    assert(fwrite(content, 1, sizeof(content), f) == sizeof(content));
    assert(fclose(f) == 0);
    assert(db_file_split(source, &m, &c, &n));
    assert(n == 2 && m.size == sizeof(content) && m.chunk_count == 2);
    assert(c[0].size == DB_CHUNK_SIZE && c[1].size == 70000 - DB_CHUNK_SIZE);
    assert(db_file_join(&m, c, n, target));
    f = fopen(target, "rb");
    assert(f);
    memset(content, 0, sizeof(content));
    assert(fread(content, 1, sizeof(content), f) == sizeof(content));
    assert(fclose(f) == 0);
    for (i = 0; i < sizeof(content); i++)
        assert(content[i] == (uint8_t)(i * 31u));
    db_file_free(&m, c, n);
    DeleteFileA(source);
    DeleteFileA(target);
    return 0;
}
