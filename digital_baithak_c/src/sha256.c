#include "sha256.h"
#include <stdio.h>
#ifdef _WIN32
#include <bcrypt.h>
#include <windows.h>
int db_sha256(const uint8_t *data, size_t size, uint8_t digest[32]) {
    BCRYPT_ALG_HANDLE a = NULL;
    BCRYPT_HASH_HANDLE h = NULL;
    NTSTATUS s = BCryptOpenAlgorithmProvider(&a, BCRYPT_SHA256_ALGORITHM, NULL, 0);
    if (s >= 0)
        s = BCryptCreateHash(a, &h, NULL, 0, NULL, 0, 0);
    if (s >= 0 && size)
        s = BCryptHashData(h, (PUCHAR)data, (ULONG)size, 0);
    if (s >= 0)
        s = BCryptFinishHash(h, digest, 32, 0);
    if (h)
        BCryptDestroyHash(h);
    if (a)
        BCryptCloseAlgorithmProvider(a, 0);
    return s >= 0;
}
int db_sha256_file(const char *path, char hex[65]) {
    BCRYPT_ALG_HANDLE a = NULL;
    BCRYPT_HASH_HANDLE h = NULL;
    DWORD object_size = 0, got = 0;
    PUCHAR object = NULL;
    UCHAR block[65536], digest[32];
    FILE *f = NULL;
    NTSTATUS s = BCryptOpenAlgorithmProvider(&a, BCRYPT_SHA256_ALGORITHM, NULL, 0);
    if (s < 0)
        goto done;
    s = BCryptGetProperty(a, BCRYPT_OBJECT_LENGTH, (PUCHAR)&object_size, sizeof(object_size), &got,
                          0);
    if (s < 0)
        goto done;
    object = (PUCHAR)HeapAlloc(GetProcessHeap(), 0, object_size);
    if (!object)
        goto done;
    s = BCryptCreateHash(a, &h, object, object_size, NULL, 0, 0);
    if (s < 0)
        goto done;
    f = fopen(path, "rb");
    if (!f)
        goto done;
    for (;;) {
        size_t n = fread(block, 1, sizeof(block), f);
        if (n && BCryptHashData(h, block, (ULONG)n, 0) < 0)
            goto done;
        if (n < sizeof(block)) {
            if (ferror(f))
                goto done;
            break;
        }
    }
    if (BCryptFinishHash(h, digest, 32, 0) < 0)
        goto done;
    db_digest_hex(digest, hex);
    fclose(f);
    BCryptDestroyHash(h);
    BCryptCloseAlgorithmProvider(a, 0);
    HeapFree(GetProcessHeap(), 0, object);
    return 1;
done:
    if (f)
        fclose(f);
    if (h)
        BCryptDestroyHash(h);
    if (a)
        BCryptCloseAlgorithmProvider(a, 0);
    if (object)
        HeapFree(GetProcessHeap(), 0, object);
    return 0;
}
#else
#include <openssl/sha.h>
int db_sha256(const uint8_t *data, size_t size, uint8_t digest[32]) {
    return SHA256(data, size, digest) != NULL;
}
int db_sha256_file(const char *path, char hex[65]) {
    FILE *f = fopen(path, "rb");
    unsigned char b[65536], d[32];
    SHA256_CTX c;
    size_t n;
    if (!f)
        return 0;
    SHA256_Init(&c);
    while ((n = fread(b, 1, sizeof(b), f)) > 0)
        SHA256_Update(&c, b, n);
    if (ferror(f)) {
        fclose(f);
        return 0;
    }
    fclose(f);
    SHA256_Final(d, &c);
    db_digest_hex(d, hex);
    return 1;
}
#endif
void db_digest_hex(const uint8_t d[32], char h[65]) {
    static const char x[] = "0123456789abcdef";
    size_t i;
    for (i = 0; i < 32; i++) {
        h[2 * i] = x[d[i] >> 4];
        h[2 * i + 1] = x[d[i] & 15];
    }
    h[64] = 0;
}
