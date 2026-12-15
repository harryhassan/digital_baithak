#include "db.h"
#include <stdlib.h>
#include <string.h>
static int addr_equal(const struct sockaddr_in *a, const struct sockaddr_in *b) {
    return a->sin_family == b->sin_family && a->sin_port == b->sin_port &&
           a->sin_addr.s_addr == b->sin_addr.s_addr;
}
static void raw_send(DbTransport *t, const uint8_t *b, size_t n, const struct sockaddr_in *a) {
    sendto(t->socket, (const char *)b, (int)n, 0, (const struct sockaddr *)a, sizeof(*a));
}
static void ack_packet(DbTransport *t, uint32_t seq, const struct sockaddr_in *a) {
    uint8_t b[DB_HEADER_SIZE];
    size_t n;
    DbPacket p = {DB_ACK, seq, "", NULL, 0};
    strcpy(p.sender, t->id);
    if (db_packet_encode(&p, b, sizeof(b), &n))
        raw_send(t, b, n, a);
}
static int seen_before(DbTransport *t, const char *id, uint32_t seq,
                       const struct sockaddr_in *from) {
    size_t i;
    for (i = 0; i < 4096; i++)
        if (t->seen[i].used && t->seen[i].seq == seq && !strcmp(t->seen[i].sender, id) &&
            addr_equal(&t->seen[i].address, from))
            return 1;
    return 0;
}
static void seen_add(DbTransport *t, const char *id, uint32_t seq, const struct sockaddr_in *from) {
    strcpy(t->seen[t->seen_next].sender, id);
    t->seen[t->seen_next].seq = seq;
    t->seen[t->seen_next].address = *from;
    t->seen[t->seen_next].used = 1;
    t->seen_next = (t->seen_next + 1) % 4096;
}
static void retry_pending(DbTransport *t) {
    size_t i;
    ULONGLONG now = GetTickCount64();
    for (i = 0; i < DB_PENDING_CAP; i++) {
        uint8_t resend[DB_MAX_DATAGRAM];
        size_t size = 0;
        struct sockaddr_in address;
        EnterCriticalSection(&t->lock);
        DbPending *p = &t->pending[i];
        if (p->used == 1 && !p->acked && !p->failed &&
            now - p->sent_at >= (ULONGLONG)t->ack_timeout_ms) {
            if (p->retries >= t->max_retries) {
                p->failed = 1;
                WakeAllConditionVariable(&t->changed);
            } else {
                p->retries++;
                p->sent_at = now;
                size = p->size;
                address = p->address;
                memcpy(resend, p->bytes, size);
            }
        }
        LeaveCriticalSection(&t->lock);
        if (size)
            raw_send(t, resend, size, &address);
    }
}
static DWORD WINAPI receive_loop(void *ctx) {
    DbTransport *t = (DbTransport *)ctx;
    uint8_t bytes[DB_MAX_DATAGRAM];
    while (InterlockedCompareExchange(&t->running, 1, 1)) {
        struct sockaddr_in from;
        int alen = sizeof(from);
        int n =
            recvfrom(t->socket, (char *)bytes, sizeof(bytes), 0, (struct sockaddr *)&from, &alen);
        if (n > 0) {
            DbPacket p;
            DbHandler handlers[64];
            size_t i, count = 0;
            int accepted = 1, duplicate = 0;
            if (!db_packet_decode(bytes, (size_t)n, &p))
                continue;
            if (p.type == DB_ACK) {
                EnterCriticalSection(&t->lock);
                for (i = 0; i < DB_PENDING_CAP; i++)
                    if (t->pending[i].used && t->pending[i].seq == p.sequence &&
                        addr_equal(&t->pending[i].address, &from)) {
                        t->pending[i].acked = 1;
                        t->pending[i].completed_at = GetTickCount64();
                        WakeAllConditionVariable(&t->changed);
                        break;
                    }
                LeaveCriticalSection(&t->lock);
                continue;
            }
            EnterCriticalSection(&t->lock);
            duplicate = p.type != DB_HEARTBEAT && seen_before(t, p.sender, p.sequence, &from);
            for (i = 0; i < t->handler_count; i++)
                if (t->handlers[i].type == p.type)
                    handlers[count++] = t->handlers[i];
            LeaveCriticalSection(&t->lock);
            if (duplicate) {
                ack_packet(t, p.sequence, &from);
                continue;
            }
            if (!count)
                continue;
            for (i = 0; i < count; i++)
                if (!handlers[i].callback(handlers[i].context, &p, &from))
                    accepted = 0;
            if (accepted && p.type != DB_HEARTBEAT) {
                EnterCriticalSection(&t->lock);
                seen_add(t, p.sender, p.sequence, &from);
                LeaveCriticalSection(&t->lock);
                ack_packet(t, p.sequence, &from);
            }
        }
        retry_pending(t);
    }
    return 0;
}
int db_transport_open(DbTransport *t, const char *host, unsigned port, const char *id) {
    WSADATA w;
    struct sockaddr_in a;
    DWORD timeout = 50;
    BOOL broadcast = TRUE;
    memset(t, 0, sizeof(*t));
    if (WSAStartup(MAKEWORD(2, 2), &w))
        return 0;
    t->socket = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (t->socket == INVALID_SOCKET)
        return 0;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons((u_short)port);
    if (!host || !strcmp(host, "0.0.0.0"))
        a.sin_addr.s_addr = htonl(INADDR_ANY);
    else
        a.sin_addr.s_addr = inet_addr(host);
    if (bind(t->socket, (struct sockaddr *)&a, sizeof(a)) == SOCKET_ERROR)
        return 0;
    setsockopt(t->socket, SOL_SOCKET, SO_RCVTIMEO, (const char *)&timeout, sizeof(timeout));
    setsockopt(t->socket, SOL_SOCKET, SO_BROADCAST, (const char *)&broadcast, sizeof(broadcast));
    strncpy(t->id, id, 8);
    t->id[8] = 0;
    t->ack_timeout_ms = 250;
    t->max_retries = 8;
    InitializeCriticalSection(&t->lock);
    InitializeConditionVariable(&t->changed);
    InterlockedExchange(&t->running, 1);
    t->thread = CreateThread(NULL, 0, receive_loop, t, 0, NULL);
    return t->thread != NULL;
}
void db_transport_close(DbTransport *t) {
    size_t i;
    if (!t || !t->thread)
        return;
    InterlockedExchange(&t->running, 0);
    shutdown(t->socket, SD_BOTH);
    closesocket(t->socket);
    WaitForSingleObject(t->thread, 2000);
    CloseHandle(t->thread);
    for (i = 0; i < DB_PENDING_CAP; i++)
        free(t->pending[i].bytes);
    DeleteCriticalSection(&t->lock);
    WSACleanup();
    t->thread = NULL;
}
int db_transport_register(DbTransport *t, uint16_t type, DbPacketHandler cb, void *ctx) {
    EnterCriticalSection(&t->lock);
    if (t->handler_count >= 64) {
        LeaveCriticalSection(&t->lock);
        return 0;
    }
    t->handlers[t->handler_count++] = (DbHandler){type, cb, ctx};
    LeaveCriticalSection(&t->lock);
    return 1;
}
int db_transport_wait(DbTransport *t, uint32_t seq, const struct sockaddr_in *a, unsigned timeout) {
    ULONGLONG end = GetTickCount64() + timeout;
    int result = 0;
    EnterCriticalSection(&t->lock);
    for (;;) {
        size_t i;
        DbPending *p = NULL;
        for (i = 0; i < DB_PENDING_CAP; i++)
            if (t->pending[i].used == 1 && t->pending[i].seq == seq &&
                addr_equal(&t->pending[i].address, a)) {
                p = &t->pending[i];
                break;
            }
        if (!p)
            break;
        if (p->acked) {
            free(p->bytes);
            memset(p, 0, sizeof(*p));
            result = 1;
            break;
        }
        if (p->failed || GetTickCount64() >= end) {
            free(p->bytes);
            memset(p, 0, sizeof(*p));
            break;
        }
        SleepConditionVariableCS(&t->changed, &t->lock, (DWORD)(end - GetTickCount64()));
    }
    LeaveCriticalSection(&t->lock);
    return result;
}
uint32_t db_transport_send(DbTransport *t, uint16_t type, const void *payload, size_t size,
                           const struct sockaddr_in *a, int reliable) {
    DbPacket p;
    uint8_t bytes[DB_MAX_DATAGRAM];
    size_t n, i, slot = DB_PENDING_CAP;
    uint32_t seq;
    if (type < DB_JOIN || type > DB_CHAT_SYNC || type == DB_ACK ||
        size > DB_MAX_DATAGRAM - DB_HEADER_SIZE)
        return 0;
    if (type == DB_HEARTBEAT)
        reliable = 0;
    EnterCriticalSection(&t->lock);
    seq = db_next_sequence(&t->sequence);
    if (reliable) {
        ULONGLONG now = GetTickCount64();
        for (i = 0; i < DB_PENDING_CAP; i++) {
            DbPending *q = &t->pending[i];
            if (q->used == 1 && (q->acked || q->failed) && now - q->completed_at > 1000) {
                free(q->bytes);
                memset(q, 0, sizeof(*q));
            }
            if (!q->used) {
                slot = i;
                q->used = 2;
                q->seq = seq;
                q->address = *a;
                break;
            }
        }
        if (slot == DB_PENDING_CAP) {
            LeaveCriticalSection(&t->lock);
            return 0;
        }
    }
    LeaveCriticalSection(&t->lock);
    memset(&p, 0, sizeof(p));
    p.type = type;
    p.sequence = seq;
    strcpy(p.sender, t->id);
    p.payload = (const uint8_t *)payload;
    p.payload_size = (uint32_t)size;
    if (!db_packet_encode(&p, bytes, sizeof(bytes), &n)) {
        if (reliable) {
            EnterCriticalSection(&t->lock);
            memset(&t->pending[slot], 0, sizeof(t->pending[slot]));
            LeaveCriticalSection(&t->lock);
        }
        return 0;
    }
    if (reliable) {
        EnterCriticalSection(&t->lock);
        DbPending *q = &t->pending[slot];
        q->bytes = (uint8_t *)malloc(n);
        if (!q->bytes) {
            memset(q, 0, sizeof(*q));
            LeaveCriticalSection(&t->lock);
            return 0;
        }
        q->size = n;
        q->sent_at = GetTickCount64();
        q->used = 1;
        memcpy(q->bytes, bytes, n);
        LeaveCriticalSection(&t->lock);
    }
    raw_send(t, bytes, n, a);
    return seq;
}
