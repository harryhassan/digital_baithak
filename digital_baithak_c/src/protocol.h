#ifndef DB_PROTOCOL_H
#define DB_PROTOCOL_H
#include <stddef.h>
#include <stdint.h>
#define DB_MAGIC 0xDB
#define DB_VERSION 1
#define DB_HEADER_SIZE 8
#define DB_MAX_DATAGRAM 60000
#define DB_CHUNK_SIZE 65536
typedef enum {
    DB_JOIN = 1,
    DB_PEER_LIST,
    DB_HEARTBEAT,
    DB_LEAVE,
    DB_CHAT_MSG,
    DB_ACK,
    DB_FILE_ANNOUNCE,
    DB_CHUNK_STORE,
    DB_CHUNK_REQUEST,
    DB_CHUNK_DATA,
    DB_PRIVATE_MSG,
    DB_ID_ASSIGN,
    DB_CHAT_SYNC
} DbMessageType;
typedef struct {
    uint8_t type;
    uint16_t sequence;
    char sender[9];
    const uint8_t *payload;
    uint16_t payload_size;
} DbPacket;
int db_packet_encode(const DbPacket *packet, uint8_t *output, size_t capacity, size_t *written);
int db_packet_decode(const uint8_t *input, size_t size, DbPacket *packet);
uint32_t db_next_sequence(uint32_t *sequence);
#endif
