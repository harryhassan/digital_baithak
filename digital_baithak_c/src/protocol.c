#include "protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static void put16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)v;
}
static uint16_t get16(const uint8_t *p) { return (uint16_t)(((uint16_t)p[0] << 8) | p[1]); }
int db_packet_encode(const DbPacket *p, uint8_t *out, size_t cap, size_t *written) {
    unsigned long peer;
    if (!p || !out || !written || p->type < DB_JOIN || p->type > DB_CHAT_SYNC ||
        p->sequence > 65535 || p->payload_size > DB_MAX_DATAGRAM - DB_HEADER_SIZE ||
        cap < DB_HEADER_SIZE + p->payload_size || (!p->payload && p->payload_size))
        return 0;
    peer = strtoul(p->sender, NULL, 16);
    if (peer > 255)
        return 0;
    out[0] = DB_MAGIC;
    out[1] = DB_VERSION;
    out[2] = p->type;
    out[3] = (uint8_t)peer;
    put16(out + 4, (uint16_t)p->sequence);
    put16(out + 6, (uint16_t)p->payload_size);
    if (p->payload_size)
        memcpy(out + DB_HEADER_SIZE, p->payload, p->payload_size);
    *written = DB_HEADER_SIZE + p->payload_size;
    return 1;
}
int db_packet_decode(const uint8_t *in, size_t size, DbPacket *p) {
    uint8_t type;
    uint16_t payload;
    if (!in || !p || size < DB_HEADER_SIZE || size > DB_MAX_DATAGRAM || in[0] != DB_MAGIC ||
        in[1] != DB_VERSION)
        return 0;
    type = in[2];
    payload = get16(in + 6);
    if (type < DB_JOIN || type > DB_CHAT_SYNC || payload != size - DB_HEADER_SIZE)
        return 0;
    memset(p, 0, sizeof(*p));
    p->type = type;
    p->sequence = get16(in + 4);
    _snprintf(p->sender, sizeof(p->sender), "%02X", in[3]);
    p->payload = in + DB_HEADER_SIZE;
    p->payload_size = payload;
    return 1;
}
uint32_t db_next_sequence(uint32_t *s) {
    if (!s)
        return 0;
    *s = (*s + 1u) & 0xffffu;
    if (!*s)
        *s = 1;
    return *s;
}
