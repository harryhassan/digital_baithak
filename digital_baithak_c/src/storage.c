#include "db.h"
#include "json.h"
#include "sha256.h"
#include <bcrypt.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static void file_hash(const uint8_t *data, size_t n, char hex[65]) {
    uint8_t d[32];
    db_sha256(data, n, d);
    db_digest_hex(d, hex);
}
static void peer_score(const char *file, uint32_t chunk, const char *peer, uint8_t score[32]) {
    char key[96];
    snprintf(key, sizeof(key), "%s:%u:%s", file, chunk, peer);
    db_sha256((const uint8_t *)key, strlen(key), score);
}
static void rendezvous_order(const char *file, uint32_t chunk, DbPeer *peers, size_t n,
                             size_t *order) {
    size_t i, j;
    uint8_t a[32], b[32];
    for (i = 0; i < n; i++)
        order[i] = i;
    for (i = 0; i < n; i++)
        for (j = i + 1; j < n; j++) {
            peer_score(file, chunk, peers[order[i]].id, a);
            peer_score(file, chunk, peers[order[j]].id, b);
            if (memcmp(b, a, 32) > 0) {
                size_t t = order[i];
                order[i] = order[j];
                order[j] = t;
            }
        }
}
static int build_placements(const char *file, size_t chunks, DbPeer *peers, size_t count,
                            size_t **out) {
    size_t *holders, *loads, order[DB_PEER_CAP], i, j, selected, best, replicas;
    if (!count || count > DB_PEER_CAP || count < 2)
        return 0;
    holders = (size_t *)malloc((chunks ? chunks : 1) * 2 * sizeof(*holders));
    loads = (size_t *)calloc(count, sizeof(*loads));
    if (!holders || !loads) {
        free(holders);
        free(loads);
        return 0;
    }
    replicas = count >= 3 ? 2 : 1;
    for (i = 0; i < chunks; ++i) {
        holders[i * 2] = DB_PEER_CAP;
        holders[i * 2 + 1] = DB_PEER_CAP;
        rendezvous_order(file, (uint32_t)i, peers, count, order);
        selected = 0;
        while (selected < replicas) {
            best = count;
            for (j = 0; j < count; ++j) {
                size_t candidate = order[j], k;
                int already_selected = 0;
                for (k = 0; k < selected; ++k)
                    if (holders[i * 2 + k] == candidate)
                        already_selected = 1;
                if (already_selected)
                    continue;
                if (best == count || loads[candidate] < loads[best])
                    best = candidate;
            }
            if (best == count) {
                free(holders);
                free(loads);
                return 0;
            }
            holders[i * 2 + selected++] = best;
            ++loads[best];
        }
    }
    free(loads);
    *out = holders;
    return 1;
}
int db_file_split(const char *path, DbManifest *m, DbChunk **out, size_t *out_count) {
    FILE *f = NULL;
    __int64 file_size;
    size_t count, i;
    DbChunk *chunks = NULL;
    memset(m, 0, sizeof(*m));
    *out = NULL;
    *out_count = 0;
    f = fopen(path, "rb");
    if (!f)
        return 0;
    if (_fseeki64(f, 0, SEEK_END) || ((file_size = _ftelli64(f)) < 0) ||
        _fseeki64(f, 0, SEEK_SET)) {
        fclose(f);
        return 0;
    }
    count = (size_t)((file_size + DB_CHUNK_SIZE - 1) / DB_CHUNK_SIZE);
    if (count > DB_CHUNK_CAP) {
        fclose(f);
        return 0;
    }
    m->chunk_hashes = (char (*)[65])calloc(count ? count : 1, 65);
    chunks = (DbChunk *)calloc(count ? count : 1, sizeof(*chunks));
    if (!m->chunk_hashes || !chunks) {
        fclose(f);
        free(m->chunk_hashes);
        free(chunks);
        return 0;
    }
    for (i = 0; i < count; i++) {
        chunks[i].data = (uint8_t *)malloc(DB_CHUNK_SIZE);
        if (!chunks[i].data)
            goto fail;
        chunks[i].size = fread(chunks[i].data, 1, DB_CHUNK_SIZE, f);
        if (chunks[i].size == 0 || ferror(f))
            goto fail;
        chunks[i].index = (uint32_t)i;
        file_hash(chunks[i].data, chunks[i].size, chunks[i].sha256);
        strcpy(m->chunk_hashes[i], chunks[i].sha256);
    }
    if (fclose(f) != 0) {
        f = NULL;
        goto fail_closed;
    }
    f = NULL;
    if (!db_sha256_file(path, m->id))
        goto fail_closed;
    strcpy(m->sha256, m->id);
    m->size = (uint64_t)file_size;
    m->chunk_count = count;
    {
        const char *base = strrchr(path, '\\');
        const char *slash = strrchr(path, '/');
        if (slash && (!base || slash > base))
            base = slash;
        strncpy(m->name, base ? base + 1 : path, sizeof(m->name) - 1);
    }
    *out = chunks;
    *out_count = count;
    return 1;
fail:
    if (f)
        fclose(f);
fail_closed:
    for (i = 0; i < count; i++)
        free(chunks[i].data);
    free(chunks);
    free(m->chunk_hashes);
    memset(m, 0, sizeof(*m));
    return 0;
}
void db_file_free(DbManifest *m, DbChunk *c, size_t n) {
    size_t i;
    if (c)
        for (i = 0; i < n; i++)
            free(c[i].data);
    free(c);
    if (m) {
        free(m->chunk_hashes);
        memset(m, 0, sizeof(*m));
    }
}
int db_file_join(const DbManifest *m, DbChunk *chunks, size_t n, const char *path) {
    char temp[MAX_PATH], hash[65];
    size_t i, j;
    FILE *out;
    uint8_t digest[32];
    if (!m || n != m->chunk_count || !m->id[0])
        return 0;
    snprintf(temp, sizeof(temp), "%s.%08lX.part", path, (unsigned long)GetTickCount());
    out = fopen(temp, "wb");
    if (!out)
        return 0;
    for (i = 0; i < m->chunk_count; i++) {
        DbChunk *c = NULL;
        size_t expected = (size_t)((m->size - (uint64_t)i * DB_CHUNK_SIZE) > DB_CHUNK_SIZE
                                       ? DB_CHUNK_SIZE
                                       : m->size - (uint64_t)i * DB_CHUNK_SIZE);
        for (j = 0; j < n; j++)
            if (chunks[j].index == i) {
                c = &chunks[j];
                break;
            }
        if (!c || c->size != expected || strcmp(c->sha256, m->chunk_hashes[i])) {
            fprintf(stderr, "join bad chunk %zu size=%zu expected=%zu hash=%d\\n", i,
                    c ? c->size : 0, expected, c ? strcmp(c->sha256, m->chunk_hashes[i]) : -1);
            goto fail;
        }
        if (!db_sha256(c->data, c->size, digest))
            goto fail;
        db_digest_hex(digest, hash);
        if (strcmp(hash, m->chunk_hashes[i]) || fwrite(c->data, 1, c->size, out) != c->size)
            goto fail;
    }
    if (fclose(out) != 0) {
        DeleteFileA(temp);
        return 0;
    }
    out = NULL;
    if (!db_sha256_file(temp, hash) || strcmp(hash, m->id)) {
        fprintf(stderr, "join file hash mismatch\\n");
        DeleteFileA(temp);
        return 0;
    }
    if (!MoveFileExA(temp, path, MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
        DeleteFileA(temp);
        return 0;
    }
    return 1;
fail:
    if (out)
        fclose(out);
    DeleteFileA(temp);
    return 0;
}

static int hex_decode(const char *s, uint8_t *out, size_t n) {
    size_t i;
    for (i = 0; i < n; i++) {
        unsigned a, b;
        char x = s[2 * i], y = s[2 * i + 1];
        a = x >= '0' && x <= '9'   ? x - '0'
            : x >= 'a' && x <= 'f' ? x - 'a' + 10
            : x >= 'A' && x <= 'F' ? x - 'A' + 10
                                   : 99;
        b = y >= '0' && y <= '9'   ? y - '0'
            : y >= 'a' && y <= 'f' ? y - 'a' + 10
            : y >= 'A' && y <= 'F' ? y - 'A' + 10
                                   : 99;
        if (a > 15 || b > 15)
            return 0;
        out[i] = (uint8_t)((a << 4) | b);
    }
    return s[2 * n] == 0;
}
static void hex_encode(const uint8_t *in, size_t n, char *out) {
    static const char h[] = "0123456789abcdef";
    size_t i;
    for (i = 0; i < n; i++) {
        out[2 * i] = h[in[i] >> 4];
        out[2 * i + 1] = h[in[i] & 15];
    }
    out[2 * n] = 0;
}
static DbStoredFile *find_file(DbStorage *s, const char *id) {
    size_t i;
    for (i = 0; i < s->file_count; i++)
        if (s->files[i].used && !strcmp(s->files[i].manifest.id, id))
            return &s->files[i];
    return NULL;
}
static DbLocalChunk *find_chunk(DbStorage *s, const char *id, uint32_t index) {
    size_t i;
    for (i = 0; i < s->local_count; i++)
        if (s->local[i].index == index && !strcmp(s->local[i].file_id, id))
            return &s->local[i];
    return NULL;
}
static int local_add(DbStorage *s, const char *id, uint32_t index, const uint8_t *data,
                     size_t size) {
    DbLocalChunk *c = find_chunk(s, id, index);
    char path[MAX_PATH];
    FILE *f;
    if (snprintf(path, sizeof(path), "%s\\%s_%u.chunk", s->chunk_directory, id, index) >=
        (int)sizeof(path))
        return 0;
    f = fopen(path, "wb");
    if (!f)
        return 0;
    if (size && fwrite(data, 1, size, f) != size) {
        fclose(f);
        DeleteFileA(path);
        return 0;
    }
    if (fclose(f) != 0) {
        DeleteFileA(path);
        return 0;
    }
    if (!c) {
        if (s->local_count == s->local_capacity) {
            size_t cap = s->local_capacity ? s->local_capacity * 2 : 64;
            DbLocalChunk *p = (DbLocalChunk *)realloc(s->local, cap * sizeof(*p));
            if (!p)
                return 0;
            s->local = p;
            s->local_capacity = cap;
        }
        c = &s->local[s->local_count++];
        memset(c, 0, sizeof(*c));
        strcpy(c->file_id, id);
        c->index = index;
    }
    uint8_t *copy = (uint8_t *)malloc(size ? size : 1);
    if (!copy)
        return 0;
    if (size)
        memcpy(copy, data, size);
    free(c->data);
    c->data = copy;
    c->size = size;
    {
        uint8_t d[32];
        db_sha256(data, size, d);
        db_digest_hex(d, c->sha256);
    }
    return 1;
}
static void local_remove(DbStorage *s, const char *id, uint32_t index) {
    size_t i;
    char path[MAX_PATH];
    EnterCriticalSection(&s->lock);
    for (i = 0; i < s->local_count; i++)
        if (s->local[i].index == index && !strcmp(s->local[i].file_id, id)) {
            free(s->local[i].data);
            s->local[i] = s->local[--s->local_count];
            break;
        }
    LeaveCriticalSection(&s->lock);
    snprintf(path, sizeof(path), "%s\\%s_%u.chunk", s->chunk_directory, id, index);
    DeleteFileA(path);
}
static void rollback_share(DbStorage *s, const char *id) {
    size_t i;
    EnterCriticalSection(&s->lock);
    for (i = 0; i < s->file_count; i++)
        if (s->files[i].used && !strcmp(s->files[i].manifest.id, id)) {
            free(s->files[i].manifest.chunk_hashes);
            memmove(&s->files[i], &s->files[i + 1],
                    (s->file_count - i - 1) * sizeof(s->files[0]));
            memset(&s->files[--s->file_count], 0, sizeof(s->files[0]));
            break;
        }
    for (i = 0; i < s->local_count;) {
        if (!strcmp(s->local[i].file_id, id)) {
            char path[MAX_PATH];
            snprintf(path, sizeof(path), "%s\\%s_%u.chunk", s->chunk_directory, id,
                     s->local[i].index);
            DeleteFileA(path);
            free(s->local[i].data);
            s->local[i] = s->local[--s->local_count];
        } else {
            ++i;
        }
    }
    for (i = 0; i < 32; i++)
        if (s->assemblies[i].used && !strcmp(s->assemblies[i].file_id, id)) {
            free(s->assemblies[i].data);
            free(s->assemblies[i].coverage);
            memset(&s->assemblies[i], 0, sizeof(s->assemblies[i]));
        }
    LeaveCriticalSection(&s->lock);
}
static int send_manifest(DbStorage *s, const DbManifest *m, const struct sockaddr_in *to,
                         int wait) {
    char payload[DB_MAX_DATAGRAM - DB_HEADER_SIZE], quoted[600], *p = payload;
    size_t remain = sizeof(payload), i, used = 0;
    int n;
    if (!db_json_quote(m->name, quoted, sizeof(quoted)))
        return 0;
    n = snprintf(p, remain,
                 "{\"file_id\":\"%s\",\"name\":%s,\"size\":%llu,\"chunk_size\":%u,\"chunk_count\":%"
                 "zu,\"file_sha256\":\"%s\",\"chunk_sha256\":[",
                 m->id, quoted, (unsigned long long)m->size, DB_CHUNK_SIZE, m->chunk_count,
                 m->sha256);
    if (n < 0 || (size_t)n >= remain)
        return 0;
    used = (size_t)n;
    for (i = 0; i < m->chunk_count; i++) {
        n = snprintf(payload + used, remain - used, "%s\"%s\"", i ? "," : "", m->chunk_hashes[i]);
        if (n < 0 || (size_t)n >= remain - used)
            return 0;
        used += (size_t)n;
    }
    n = snprintf(payload + used, remain - used, "]}");
    if (n < 0 || (size_t)n >= remain - used)
        return 0;
    used += (size_t)n;
    uint32_t seq = db_transport_send(s->transport, DB_FILE_ANNOUNCE, payload, used, to, 1);
    return seq && (!wait || db_transport_wait(s->transport, seq, to, 4000));
}
static int send_chunk_fragments(DbStorage *s, const char *file_id, uint32_t index, const DbChunk *c,
                                const struct sockaddr_in *to, uint16_t type,
                                const uint8_t transfer[16], int wait_ack) {
    uint8_t file_digest[32], chunk_digest[32], payload[DB_MAX_DATAGRAM - DB_HEADER_SIZE];
    size_t max = DB_MAX_DATAGRAM - DB_HEADER_SIZE - 100, count = (c->size + max - 1) / max, i;
    uint8_t *file_raw = file_digest, *chunk_raw = chunk_digest;
    if (!count)
        count = 1;
    if (count > 65535 || !hex_decode(file_id, file_raw, 32) ||
        !hex_decode(c->sha256, chunk_raw, 32))
        return 0;
    for (i = 0; i < count; i++) {
        size_t offset = i * max, len = c->size > offset ? c->size - offset : 0;
        if (len > max)
            len = max;
        memcpy(payload, file_digest, 32);
        payload[32] = (uint8_t)(index >> 24);
        payload[33] = (uint8_t)(index >> 16);
        payload[34] = (uint8_t)(index >> 8);
        payload[35] = (uint8_t)index;
        memcpy(payload + 36, chunk_digest, 32);
        payload[68] = (uint8_t)(c->size >> 24);
        payload[69] = (uint8_t)(c->size >> 16);
        payload[70] = (uint8_t)(c->size >> 8);
        payload[71] = (uint8_t)c->size;
        memcpy(payload + 72, transfer, 16);
        payload[88] = (uint8_t)(i >> 8);
        payload[89] = (uint8_t)i;
        payload[90] = (uint8_t)(count >> 8);
        payload[91] = (uint8_t)count;
        payload[92] = (uint8_t)(offset >> 24);
        payload[93] = (uint8_t)(offset >> 16);
        payload[94] = (uint8_t)(offset >> 8);
        payload[95] = (uint8_t)offset;
        payload[96] = (uint8_t)(len >> 24);
        payload[97] = (uint8_t)(len >> 16);
        payload[98] = (uint8_t)(len >> 8);
        payload[99] = (uint8_t)len;
        if (len)
            memcpy(payload + 100, c->data + offset, len);
        uint32_t seq = db_transport_send(s->transport, type, payload, 100 + len, to, 1);
        if (!seq) {
            fprintf(stderr, "chunk send got no seq idx=%u frag=%zu\\n", index, i);
            return 0;
        }
        if (wait_ack && !db_transport_wait(s->transport, seq, to, 4000)) {
            fprintf(stderr, "chunk ack failed idx=%u frag=%zu to=%u\\n", index, i,
                    ntohs(to->sin_port));
            return 0;
        }
    }
    return 1;
}
static int handle_announce(DbStorage *s, const DbPacket *p) {
    char json[DB_MAX_DATAGRAM - DB_HEADER_SIZE + 1], id[65], name[260], digest[65], raw[96],
        hash[65];
    uint64_t size, count, chunk_size;
    DbManifest m;
    const char *item;
    size_t item_size, cursor = 0, i;
    if (p->payload_size >= sizeof(json))
        return 0;
    memcpy(json, p->payload, p->payload_size);
    json[p->payload_size] = 0;
    if (!db_json_string(json, p->payload_size, "file_id", id, sizeof(id)) ||
        !db_json_string(json, p->payload_size, "name", name, sizeof(name)) ||
        !db_json_uint(json, p->payload_size, "size", &size) ||
        !db_json_uint(json, p->payload_size, "chunk_size", &chunk_size) ||
        chunk_size != DB_CHUNK_SIZE ||
        !db_json_uint(json, p->payload_size, "chunk_count", &count) || count > DB_CHUNK_CAP ||
        !db_json_string(json, p->payload_size, "file_sha256", digest, sizeof(digest)) ||
        strcmp(id, digest) || strlen(id) != 64 || !hex_decode(id, (uint8_t *)raw, 32)) {
        fprintf(stderr, "manifest base parse rejected: %.*s\n",
                (int)(p->payload_size < 300 ? p->payload_size : 300), json);
        return 0;
    }
    memset(&m, 0, sizeof(m));
    strcpy(m.id, id);
    strcpy(m.sha256, digest);
    strncpy(m.name, name, sizeof(m.name) - 1);
    m.size = size;
    m.chunk_count = (size_t)count;
    m.chunk_hashes = (char (*)[65])calloc(count ? count : 1, 65);
    if (!m.chunk_hashes)
        return 0;
    for (i = 0; i < count; i++) {
        if (!db_json_array_item(json, p->payload_size, "chunk_sha256", &cursor, &item,
                                &item_size) ||
            item_size != 66) {
            fprintf(stderr, "manifest hash list missing %zu cursor=%zu bytes=%u \n", i, cursor,
                    p->payload_size);
            free(m.chunk_hashes);
            return 0;
        }
        if (item_size < 2 || item[0] != '"' || item[item_size - 1] != '"' || item_size != 66) {
            fprintf(stderr, "manifest hash item size %zu\n", item_size);
            free(m.chunk_hashes);
            return 0;
        }
        memcpy(hash, item + 1, 64);
        hash[64] = 0;
        if (!hex_decode(hash, (uint8_t *)raw, 32)) {
            fprintf(stderr, "manifest hash invalid %zu\n", i);
            free(m.chunk_hashes);
            return 0;
        }
        strcpy(m.chunk_hashes[i], hash);
    }
    EnterCriticalSection(&s->lock);
    DbStoredFile *f = find_file(s, id);
    if (f) {
        if (f->manifest.size != m.size || f->manifest.chunk_count != m.chunk_count ||
            strcmp(f->manifest.name, m.name)) {
            fprintf(stderr, "manifest conflict\n");
            LeaveCriticalSection(&s->lock);
            free(m.chunk_hashes);
            return 0;
        }
        free(m.chunk_hashes);
    } else if (s->file_count < DB_FILE_CAP) {
        f = &s->files[s->file_count++];
        memset(f, 0, sizeof(*f));
        f->manifest = m;
        f->used = 1;
    } else {
        LeaveCriticalSection(&s->lock);
        free(m.chunk_hashes);
        return 0;
    }
    LeaveCriticalSection(&s->lock);
    return 1;
}
static int assembly_fragment(DbStorage *s, const DbPacket *p, int download) {
    const uint8_t *b = p->payload;
    uint32_t index, total, offset, length;
    uint16_t frag, frags;
    char file_id[65], digest[65];
    uint8_t file_raw[32], hash_raw[32], transfer[16];
    DbChunkAssembly *a = NULL;
    DbDownloadSlot *d = NULL;
    size_t i, k;
    if (p->payload_size < 100)
        return 0;
    hex_encode(b, 32, file_id);
    index = ((uint32_t)b[32] << 24) | ((uint32_t)b[33] << 16) | ((uint32_t)b[34] << 8) | b[35];
    memcpy(hash_raw, b + 36, 32);
    hex_encode(hash_raw, 32, digest);
    total = ((uint32_t)b[68] << 24) | ((uint32_t)b[69] << 16) | ((uint32_t)b[70] << 8) | b[71];
    memcpy(transfer, b + 72, 16);
    frag = (uint16_t)((b[88] << 8) | b[89]);
    frags = (uint16_t)((b[90] << 8) | b[91]);
    offset = ((uint32_t)b[92] << 24) | ((uint32_t)b[93] << 16) | ((uint32_t)b[94] << 8) | b[95];
    length = ((uint32_t)b[96] << 24) | ((uint32_t)b[97] << 16) | ((uint32_t)b[98] << 8) | b[99];
    if (!total || total > DB_CHUNK_SIZE || !frags || frag >= frags || !length ||
        length != p->payload_size - 100 || offset > total || length > total - offset)
        return 0;
    hex_decode(file_id, file_raw, 32);
    EnterCriticalSection(&s->lock);
    if (download) {
        for (i = 0; i < DB_CHUNK_CAP; i++)
            if (s->downloads[i].used && !memcmp(s->downloads[i].transfer_id, transfer, 16)) {
                d = &s->downloads[i];
                break;
            }
        if (!d || strcmp(d->file_id, file_id) || d->index != index || d->total != total ||
            memcmp(d->digest, hash_raw, 32)) {
            fprintf(stderr, "data mismatch %s idx=%u transfer=%02x\n", s->transport->id, index,
                    transfer[0]);
            LeaveCriticalSection(&s->lock);
            return 0;
        }
        if (d->complete) {
            LeaveCriticalSection(&s->lock);
            return 1;
        }
        if (!d->source_id[0])
            strncpy(d->source_id, p->sender, sizeof(d->source_id) - 1);
        for (k = offset; k < offset + length; k++)
            if (d->coverage[k]) {
                if (d->data[k] != b[100 + k - offset]) {
                    LeaveCriticalSection(&s->lock);
                    return 0;
                }
            } else {
                d->coverage[k] = 1;
                d->received++;
            }
        memcpy(d->data + offset, b + 100, length);
        if (d->received == d->total) {
            uint8_t got[32];
            char h[65];
            db_sha256(d->data, d->total, got);
            db_digest_hex(got, h);
            if (strcmp(h, digest)) {
                LeaveCriticalSection(&s->lock);
                return 0;
            }
            if (!local_add(s, file_id, index, d->data, d->total)) {
                LeaveCriticalSection(&s->lock);
                return 0;
            }
            d->complete = 1;
            WakeAllConditionVariable(&s->changed);
        }
        LeaveCriticalSection(&s->lock);
        return 1;
    }
    for (i = 0; i < 32; i++)
        if (s->assemblies[i].used && !strcmp(s->assemblies[i].file_id, file_id) &&
            s->assemblies[i].index == index &&
            !memcmp(s->assemblies[i].transfer_id, transfer, 16)) {
            a = &s->assemblies[i];
            break;
        }
    if (!a) {
        DbStoredFile *f = find_file(s, file_id);
        if (!f || index >= f->manifest.chunk_count ||
            strcmp(f->manifest.chunk_hashes[index], digest)) {
            LeaveCriticalSection(&s->lock);
            return 0;
        }
        for (i = 0; i < 32; i++)
            if (!s->assemblies[i].used) {
                a = &s->assemblies[i];
                break;
            }
        if (!a) {
            LeaveCriticalSection(&s->lock);
            return 0;
        }
        memset(a, 0, sizeof(*a));
        strcpy(a->file_id, file_id);
        a->index = index;
        a->total = total;
        memcpy(a->transfer_id, transfer, 16);
        memcpy(a->digest, hash_raw, 32);
        a->data = (uint8_t *)malloc(total);
        a->coverage = (uint8_t *)calloc(total, 1);
        if (!a->data || !a->coverage) {
            free(a->data);
            free(a->coverage);
            memset(a, 0, sizeof(*a));
            LeaveCriticalSection(&s->lock);
            return 0;
        }
        a->used = 1;
        a->created = GetTickCount64();
    }
    if (a->total != total || memcmp(a->digest, hash_raw, 32)) {
        LeaveCriticalSection(&s->lock);
        return 0;
    }
    for (k = offset; k < offset + length; k++)
        if (a->coverage[k]) {
            LeaveCriticalSection(&s->lock);
            return 0;
        }
    memcpy(a->data + offset, b + 100, length);
    memset(a->coverage + offset, 1, length);
    a->received += length;
    if (a->received == a->total) {
        uint8_t got[32];
        char h[65];
        db_sha256(a->data, a->total, got);
        db_digest_hex(got, h);
        if (strcmp(h, digest) || !local_add(s, file_id, index, a->data, total)) {
            fprintf(stderr, "store verify/add failure idx=%u\n", index);
            LeaveCriticalSection(&s->lock);
            return 0;
        }
        free(a->data);
        free(a->coverage);
        memset(a, 0, sizeof(*a));
    }
    LeaveCriticalSection(&s->lock);
    return 1;
}
int db_storage_handle(void *ctx, const DbPacket *p, const struct sockaddr_in *from) {
    DbStorage *s = (DbStorage *)ctx;
    if (p->type == DB_FILE_ANNOUNCE)
        return handle_announce(s, p);
    if (p->type == DB_CHUNK_STORE)
        return assembly_fragment(s, p, 0);
    if (p->type == DB_CHUNK_DATA)
        return assembly_fragment(s, p, 1);
    if (p->type == DB_JOIN) {
        DbManifest list[DB_FILE_CAP];
        size_t i, n = db_storage_files(s, list, DB_FILE_CAP);
        for (i = 0; i < n; i++)
            send_manifest(s, &list[i], from, 0);
        for (i = 0; i < n; i++)
            free(list[i].chunk_hashes);
        return 1;
    }
    if (p->type == DB_CHUNK_REQUEST) {
        char json[512], file_id[65], digest[65], transfer_hex[33];
        uint64_t index;
        DbLocalChunk *chunk;
        uint8_t transfer[16];
        DbChunk c;
        int sent;
        if (p->payload_size >= sizeof(json))
            return 0;
        memcpy(json, p->payload, p->payload_size);
        json[p->payload_size] = 0;
        if (!db_json_string(json, p->payload_size, "file_id", file_id, sizeof(file_id)) ||
            !db_json_uint(json, p->payload_size, "chunk_index", &index) || index > UINT32_MAX ||
            !db_json_string(json, p->payload_size, "chunk_sha256", digest, sizeof(digest)) ||
            !db_json_string(json, p->payload_size, "transfer_id", transfer_hex,
                            sizeof(transfer_hex)) ||
            strlen(transfer_hex) != 32 || !hex_decode(transfer_hex, transfer, 16))
            return 0;
        EnterCriticalSection(&s->lock);
        chunk = find_chunk(s, file_id, (uint32_t)index);
        if (!chunk || strcmp(chunk->sha256, digest)) {
            LeaveCriticalSection(&s->lock);
            return 0;
        }
        memset(&c, 0, sizeof(c));
        c.index = (uint32_t)index;
        c.size = chunk->size;
        c.data = (uint8_t *)malloc(c.size ? c.size : 1);
        if (!c.data) {
            LeaveCriticalSection(&s->lock);
            return 0;
        }
        if (c.size)
            memcpy(c.data, chunk->data, c.size);
        strcpy(c.sha256, chunk->sha256);
        LeaveCriticalSection(&s->lock);
        sent =
            send_chunk_fragments(s, file_id, (uint32_t)index, &c, from, DB_CHUNK_DATA, transfer, 0);
        free(c.data);
        return sent;
    }
    return 0;
}
int db_storage_init(DbStorage *s, DbTransport *t, DbPeerTable *p, const char *directory) {
    memset(s, 0, sizeof(*s));
    s->transport = t;
    s->peers = p;
    strncpy(s->directory, directory, sizeof(s->directory) - 1);
    snprintf(s->chunk_directory, sizeof(s->chunk_directory), "chunks\\peer_%s_%lu", t->id,
             (unsigned long)GetCurrentProcessId());
    CreateDirectoryA("chunks", NULL);
    CreateDirectoryA(s->chunk_directory, NULL);
    InitializeCriticalSection(&s->lock);
    InitializeConditionVariable(&s->changed);
    s->downloads = (DbDownloadSlot *)calloc(DB_CHUNK_CAP, sizeof(*s->downloads));
    if (!s->downloads)
        return 0;
    CreateDirectoryA(directory, NULL);
    db_transport_register(t, DB_FILE_ANNOUNCE, db_storage_handle, s);
    db_transport_register(t, DB_CHUNK_STORE, db_storage_handle, s);
    db_transport_register(t, DB_CHUNK_REQUEST, db_storage_handle, s);
    db_transport_register(t, DB_CHUNK_DATA, db_storage_handle, s);
    db_transport_register(t, DB_JOIN, db_storage_handle, s);
    return 1;
}
void db_storage_wait(DbStorage *s) {
    if (s && s->rebalance_thread) {
        WaitForSingleObject(s->rebalance_thread, INFINITE);
        CloseHandle(s->rebalance_thread);
        s->rebalance_thread = NULL;
    }
}
void db_storage_free(DbStorage *s) {
    size_t i;
    db_storage_wait(s);
    for (i = 0; i < s->file_count; i++)
        free(s->files[i].manifest.chunk_hashes);
    for (i = 0; i < s->local_count; i++)
        free(s->local[i].data);
    for (i = 0; i < 32; i++) {
        free(s->assemblies[i].data);
        free(s->assemblies[i].coverage);
    }
    if (s->downloads)
        for (i = 0; i < DB_CHUNK_CAP; i++) {
            free(s->downloads[i].data);
            free(s->downloads[i].coverage);
        }
    free(s->downloads);
    free(s->local);
    {
        char pattern[MAX_PATH];
        WIN32_FIND_DATAA data;
        HANDLE h;
        if (snprintf(pattern, sizeof(pattern), "%s\\*", s->chunk_directory) <
                (int)sizeof(pattern) &&
            (h = FindFirstFileA(pattern, &data)) != INVALID_HANDLE_VALUE) {
            do {
                if (strcmp(data.cFileName, ".") && strcmp(data.cFileName, "..")) {
                    char path[MAX_PATH];
                    snprintf(path, sizeof(path), "%s\\%s", s->chunk_directory, data.cFileName);
                    DeleteFileA(path);
                }
            } while (FindNextFileA(h, &data));
            FindClose(h);
        }
        RemoveDirectoryA(s->chunk_directory);
    }
    DeleteCriticalSection(&s->lock);
}
size_t db_storage_files(DbStorage *s, DbManifest *out, size_t cap) {
    size_t i, n = 0;
    EnterCriticalSection(&s->lock);
    for (i = 0; i < s->file_count && n < cap; i++)
        if (s->files[i].used) {
            out[n] = s->files[i].manifest;
            out[n].chunk_hashes =
                (char (*)[65])malloc(out[n].chunk_count ? out[n].chunk_count * 65 : 65);
            if (out[n].chunk_hashes) {
                memcpy(out[n].chunk_hashes, s->files[i].manifest.chunk_hashes,
                       (out[n].chunk_count ? out[n].chunk_count : 1) * 65);
                n++;
            }
        }
    LeaveCriticalSection(&s->lock);
    return n;
}
int db_storage_share(DbStorage *s, const char *path) {
    DbManifest m;
    DbChunk *chunks = NULL;
    DbPeer peers[DB_PEER_CAP];
    size_t *holders = NULL;
    size_t count = 0, i, j, n, self = DB_PEER_CAP;
    uint8_t transfer[16];
    DbStoredFile *f;
    int registered = 0;
    memset(&m, 0, sizeof(m));
    n = db_peer_snapshot(s->peers, peers, DB_PEER_CAP, NULL);
    if (n < 2) {
        fprintf(stderr, "Share needs at least one other online peer.\n");
        return 0;
    }
    for (i = 0; i < n; i++)
        if (!_stricmp(peers[i].id, s->transport->id)) {
            self = i;
            break;
        }
    if (self == DB_PEER_CAP || !db_file_split(path, &m, &chunks, &count) ||
        !build_placements(m.id, count, peers, n, &holders)) {
        db_file_free(&m, chunks, count);
        free(holders);
        return 0;
    }
    EnterCriticalSection(&s->lock);
    if (s->file_count >= DB_FILE_CAP || find_file(s, m.id)) {
        LeaveCriticalSection(&s->lock);
        db_file_free(&m, chunks, count);
        free(holders);
        return 0;
    }
    f = &s->files[s->file_count];
    memset(f, 0, sizeof(*f));
    f->manifest = m;
    f->manifest.chunk_hashes = (char (*)[65])malloc((count ? count : 1) * 65);
    if (!f->manifest.chunk_hashes) {
        LeaveCriticalSection(&s->lock);
        db_file_free(&m, chunks, count);
        free(holders);
        return 0;
    }
    memcpy(f->manifest.chunk_hashes, m.chunk_hashes, (count ? count : 1) * 65);
    f->used = 1;
    s->file_count++;
    registered = 1;
    LeaveCriticalSection(&s->lock);
    for (i = 0; i < n; i++)
        if (i != self && !send_manifest(s, &m, &peers[i].address, 1))
            goto fail;
    for (i = 0; i < count; i++)
        for (j = 0; j < 2; j++) {
            size_t dest = holders[i * 2 + j];
            if (dest == DB_PEER_CAP)
                continue;
            if (dest == self) {
                EnterCriticalSection(&s->lock);
                if (!local_add(s, m.id, (uint32_t)i, chunks[i].data, chunks[i].size)) {
                    LeaveCriticalSection(&s->lock);
                    goto fail;
                }
                LeaveCriticalSection(&s->lock);
            } else {
                if (BCryptGenRandom(NULL, transfer, sizeof(transfer),
                                    BCRYPT_USE_SYSTEM_PREFERRED_RNG) < 0 ||
                    !send_chunk_fragments(s, m.id, (uint32_t)i, &chunks[i], &peers[dest].address,
                                          DB_CHUNK_STORE, transfer, 1))
                    goto fail;
            }
        }
    printf("Shared %s (%zu chunks, %s; sender stores only assigned chunks).\n", m.name, count,
           n >= 3 ? "two distinct replicas" : "one balanced replica");
    free(holders);
    db_file_free(&m, chunks, count);
    return 1;
fail:
    if (registered)
        rollback_share(s, m.id);
    fprintf(stderr, "Sharing %s failed; partial local state was cleared. You can retry.\n",
            path ? path : "file");
    free(holders);
    db_file_free(&m, chunks, count);
    return 0;
}
static void storage_rebalance_run(DbStorage *s) {
    DbPeer peers[DB_PEER_CAP];
    DbManifest files[DB_FILE_CAP];
    size_t peer_count = db_peer_snapshot(s->peers, peers, DB_PEER_CAP, NULL), file_count, i, j,
           self = DB_PEER_CAP;
    int abort_rebalance = 0;
    if (peer_count < 2)
        return;
    for (i = 0; i < peer_count; i++)
        if (!_stricmp(peers[i].id, s->transport->id)) {
            self = i;
            break;
        }
    if (self == DB_PEER_CAP)
        return;
    file_count = db_storage_files(s, files, DB_FILE_CAP);
    for (i = 0; i < file_count && !abort_rebalance; i++) {
        size_t *holders = NULL;
        DbManifest *m = &files[i];
        int file_peer_failed = 0;
        if (!build_placements(m->id, m->chunk_count, peers, peer_count, &holders)) {
            free(m->chunk_hashes);
            continue;
        }
        for (j = 0; j < m->chunk_count && !file_peer_failed; j++) {
            DbChunk copy;
            int have = 0, assigned = (holders[j * 2] == self || holders[j * 2 + 1] == self),
                safe_to_remove = 1, peer_failed = 0;
            uint8_t transfer[16];
            size_t h;
            memset(&copy, 0, sizeof(copy));
            EnterCriticalSection(&s->lock);
            {
                DbLocalChunk *c = find_chunk(s, m->id, (uint32_t)j);
                if (c) {
                    copy.index = (uint32_t)j;
                    copy.size = c->size;
                    copy.data = (uint8_t *)malloc(c->size ? c->size : 1);
                    if (copy.data) {
                        memcpy(copy.data, c->data, c->size);
                        strcpy(copy.sha256, c->sha256);
                        have = 1;
                    }
                }
            }
            LeaveCriticalSection(&s->lock);
            if (!have)
                continue;
            for (h = 0; h < 2; h++) {
                size_t target = holders[j * 2 + h];
                DbPeer current;
                if (target == DB_PEER_CAP || target == self)
                    continue;
                /* The snapshot can go stale during a rebalance. Never wait through
                   reliable retries for a peer already removed from membership. */
                if (!db_peer_find(s->peers, peers[target].id, &current)) {
                    safe_to_remove = 0;
                    continue;
                }
                if (BCryptGenRandom(NULL, transfer, sizeof(transfer),
                                    BCRYPT_USE_SYSTEM_PREFERRED_RNG) < 0 ||
                    !send_chunk_fragments(s, m->id, (uint32_t)j, &copy, &peers[target].address,
                                          DB_CHUNK_STORE, transfer, 1)) {
                    safe_to_remove = 0;
                    peer_failed = 1;
                }
                if (peer_failed)
                    break;
            }
            free(copy.data);
            if (!assigned && safe_to_remove)
                local_remove(s, m->id, (uint32_t)j);
            if (peer_failed)
                file_peer_failed = 1;
        }
        free(holders);
        free(m->chunk_hashes);
        m->chunk_hashes = NULL;
        if (file_peer_failed) {
            abort_rebalance = 1;
            break;
        }
    }
    for (; i < file_count; ++i)
        if (files[i].chunk_hashes)
            free(files[i].chunk_hashes);
}
static void storage_reset_session(DbStorage *s) {
    size_t i;
    EnterCriticalSection(&s->lock);
    for (i = 0; i < s->file_count; ++i)
        free(s->files[i].manifest.chunk_hashes);
    memset(s->files, 0, sizeof(s->files));
    s->file_count = 0;
    for (i = 0; i < s->local_count; ++i) {
        char path[MAX_PATH];
        free(s->local[i].data);
        snprintf(path, sizeof(path), "%s\\%s_%u.chunk", s->chunk_directory,
                 s->local[i].file_id, s->local[i].index);
        DeleteFileA(path);
    }
    free(s->local);
    s->local = NULL;
    s->local_count = s->local_capacity = 0;
    for (i = 0; i < 32; ++i) {
        free(s->assemblies[i].data);
        free(s->assemblies[i].coverage);
        memset(&s->assemblies[i], 0, sizeof(s->assemblies[i]));
    }
    if (s->downloads)
        for (i = 0; i < DB_CHUNK_CAP; ++i) {
            free(s->downloads[i].data);
            free(s->downloads[i].coverage);
            memset(&s->downloads[i], 0, sizeof(s->downloads[i]));
        }
    LeaveCriticalSection(&s->lock);
}
static DWORD WINAPI storage_rebalance_thread(void *context) {
    DbStorage *s = (DbStorage *)context;
    DbPeer live[DB_PEER_CAP];
    for (;;) {
        Sleep(300);
        if (db_peer_snapshot(s->peers, live, DB_PEER_CAP, NULL) <= 1)
            InterlockedExchange(&s->session_reset_pending, 1);
        if (!InterlockedCompareExchange(&s->session_reset_pending, 0, 0)) {
            storage_rebalance_run(s);
            if (db_peer_snapshot(s->peers, live, DB_PEER_CAP, NULL) <= 1)
                InterlockedExchange(&s->session_reset_pending, 1);
        }
        if (InterlockedExchange(&s->session_reset_pending, 0))
            storage_reset_session(s);
        InterlockedExchange(&s->rebalance_active, 0);
        if (!InterlockedExchange(&s->rebalance_requested, 0) ||
            InterlockedCompareExchange(&s->rebalance_active, 1, 0) != 0)
            break;
    }
    return 0;
}
void db_storage_rebalance(DbStorage *s) {
    if (!s)
        return;
    if (InterlockedCompareExchange(&s->rebalance_active, 1, 0) != 0) {
        InterlockedExchange(&s->rebalance_requested, 1);
        return;
    }
    InterlockedExchange(&s->rebalance_requested, 0);
    if (s->rebalance_thread) {
        WaitForSingleObject(s->rebalance_thread, INFINITE);
        CloseHandle(s->rebalance_thread);
        s->rebalance_thread = NULL;
    }
    s->rebalance_thread = CreateThread(NULL, 0, storage_rebalance_thread, s, 0, NULL);
    if (!s->rebalance_thread)
        InterlockedExchange(&s->rebalance_active, 0);
}
int db_storage_download(DbStorage *s, const char *file_id, const char *destination) {
    DbManifest m;
    DbChunk *chunks = NULL;
    DbPeer peers[DB_PEER_CAP];
    size_t *holders = NULL;
    size_t peer_count, i, j, base;
    DbStoredFile *f;
    int result = 0;
    if (InterlockedCompareExchange(&s->download_active, 1, 0) != 0)
        return 0;
    memset(&m, 0, sizeof(m));
    EnterCriticalSection(&s->lock);
    f = find_file(s, file_id);
    if (!f) {
        LeaveCriticalSection(&s->lock);
        goto done;
    }
    m = f->manifest;
    m.chunk_hashes = (char (*)[65])malloc((m.chunk_count ? m.chunk_count : 1) * 65);
    if (m.chunk_hashes)
        memcpy(m.chunk_hashes, f->manifest.chunk_hashes, (m.chunk_count ? m.chunk_count : 1) * 65);
    LeaveCriticalSection(&s->lock);
    if (!m.chunk_hashes)
        goto done;
    peer_count = db_peer_snapshot(s->peers, peers, DB_PEER_CAP, NULL);
    if (!build_placements(m.id, m.chunk_count, peers, peer_count, &holders))
        goto done;
    chunks = (DbChunk *)calloc(m.chunk_count ? m.chunk_count : 1, sizeof(*chunks));
    if (!chunks)
        goto done;
    for (base = 0; base < m.chunk_count; base += 8) {
        size_t end = base + 8;
        if (end > m.chunk_count)
            end = m.chunk_count;
        int waiting[8] = {0};
        for (i = base; i < end; i++) {
            DbLocalChunk *local;
            DbDownloadSlot *d = &s->downloads[i];
            char transfer_hex[33], payload[512];
            size_t used;
            EnterCriticalSection(&s->lock);
            local = find_chunk(s, file_id, (uint32_t)i);
            if (local) {
                chunks[i].data = (uint8_t *)malloc(local->size ? local->size : 1);
                if (chunks[i].data) {
                    chunks[i].index = (uint32_t)i;
                    chunks[i].size = local->size;
                    memcpy(chunks[i].data, local->data, local->size);
                    strcpy(chunks[i].sha256, m.chunk_hashes[i]);
                }
                LeaveCriticalSection(&s->lock);
                if (!chunks[i].data)
                    goto done;
                continue;
            }
            memset(d, 0, sizeof(*d));
            d->total = (uint32_t)((m.size - (uint64_t)i * DB_CHUNK_SIZE) > DB_CHUNK_SIZE
                                      ? DB_CHUNK_SIZE
                                      : m.size - (uint64_t)i * DB_CHUNK_SIZE);
            d->data = (uint8_t *)malloc(d->total ? d->total : 1);
            d->coverage = (uint8_t *)calloc(d->total ? d->total : 1, 1);
            if (!d->data || !d->coverage) {
                free(d->data);
                free(d->coverage);
                memset(d, 0, sizeof(*d));
                LeaveCriticalSection(&s->lock);
                goto done;
            }
            d->used = 1;
            d->index = (uint32_t)i;
            strcpy(d->file_id, file_id);
            if (!hex_decode(m.chunk_hashes[i], d->digest, 32) ||
                BCryptGenRandom(NULL, d->transfer_id, 16, BCRYPT_USE_SYSTEM_PREFERRED_RNG) < 0) {
                LeaveCriticalSection(&s->lock);
                goto done;
            }
            hex_encode(d->transfer_id, 16, transfer_hex);
            LeaveCriticalSection(&s->lock);
            used = (size_t)snprintf(payload, sizeof(payload),
                                    "{\"transfer_id\":\"%s\",\"file_id\":\"%s\",\"chunk_index\":%"
                                    "zu,\"chunk_sha256\":\"%s\"}",
                                    transfer_hex, file_id, i, m.chunk_hashes[i]);
            for (j = 0; j < 2; j++) {
                size_t target = holders[i * 2 + j];
                if (target != DB_PEER_CAP)
                    db_transport_send(s->transport, DB_CHUNK_REQUEST, payload, used,
                                      &peers[target].address, 1);
            }
            waiting[i - base] = 1;
        }
        for (i = base; i < end; i++)
            if (waiting[i - base]) {
                DbDownloadSlot *d = &s->downloads[i];
                EnterCriticalSection(&s->lock);
                for (unsigned tries = 0; tries < 50 && !d->complete; tries++)
                    SleepConditionVariableCS(&s->changed, &s->lock, 100);
                if (!d->complete) {
                    DbPeer live[DB_PEER_CAP];
                    size_t live_count, k, request_size;
                    char transfer_hex[33], retry[512];
                    hex_encode(d->transfer_id, 16, transfer_hex);
                    request_size = (size_t)snprintf(retry, sizeof(retry),
                                                    "{\"transfer_id\":\"%s\",\"file_id\":\"%s\","
                                                    "\"chunk_index\":%zu,\"chunk_sha256\":\"%s\"}",
                                                    transfer_hex, file_id, i, m.chunk_hashes[i]);
                    LeaveCriticalSection(&s->lock);
                    live_count = db_peer_snapshot(s->peers, live, DB_PEER_CAP, s->transport->id);
                    for (k = 0; k < live_count; k++)
                        db_transport_send(s->transport, DB_CHUNK_REQUEST, retry, request_size,
                                          &live[k].address, 0);
                    EnterCriticalSection(&s->lock);
                    for (unsigned tries = 0; tries < 50 && !d->complete; tries++)
                        SleepConditionVariableCS(&s->changed, &s->lock, 100);
                }
                if (!d->complete) {
                    free(d->data);
                    free(d->coverage);
                    memset(d, 0, sizeof(*d));
                    LeaveCriticalSection(&s->lock);
                    fprintf(stderr, "No live replica returned chunk %zu.\n", i);
                    goto done;
                }
                chunks[i].index = (uint32_t)i;
                chunks[i].data = d->data;
                chunks[i].size = d->total;
                strcpy(chunks[i].sha256, m.chunk_hashes[i]);
                d->data = NULL;
                free(d->coverage);
                d->coverage = NULL;
                LeaveCriticalSection(&s->lock);
            }
    }
    if (!db_file_join(&m, chunks, m.chunk_count, destination))
        goto done;
    result = 1;
done:
    if (chunks)
        for (i = 0; i < m.chunk_count; i++)
            free(chunks[i].data);
    free(chunks);
    free(holders);
    free(m.chunk_hashes);
    InterlockedExchange(&s->download_active, 0);
    return result;
}
