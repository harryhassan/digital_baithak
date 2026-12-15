#ifndef DB_H
#define DB_H
#include "protocol.h"
#include <windows.h>
#include <winsock2.h>
#include <ws2tcpip.h>
#define DB_PEER_CAP 255
#define DB_PENDING_CAP 1024
#define DB_FILE_CAP 128
#define DB_CHUNK_CAP 4096
#define DB_TEXT_CAP 4096
typedef struct {
    char id[9], name[64], host[64];
    unsigned short port;
    struct sockaddr_in address;
    double last_seen;
    int active;
} DbPeer;
typedef int (*DbPacketHandler)(void *, const DbPacket *, const struct sockaddr_in *);
typedef struct {
    uint16_t type;
    DbPacketHandler callback;
    void *context;
} DbHandler;
typedef struct {
    uint32_t seq;
    struct sockaddr_in address;
    uint8_t *bytes;
    size_t size;
    unsigned retries;
    ULONGLONG sent_at, completed_at;
    int used, acked, failed;
} DbPending;
typedef struct {
    char sender[9];
    uint32_t seq;
    struct sockaddr_in address;
    int used;
} DbSeen;
typedef struct {
    SOCKET socket;
    char id[9];
    uint32_t sequence;
    CRITICAL_SECTION lock;
    CONDITION_VARIABLE changed;
    HANDLE thread;
    volatile LONG running;
    DbPending pending[DB_PENDING_CAP];
    DbSeen seen[4096];
    size_t seen_next;
    DbHandler handlers[64];
    size_t handler_count;
    double ack_timeout_ms;
    unsigned max_retries;
} DbTransport;
typedef struct {
    uint32_t index;
    uint8_t *data;
    size_t size;
    char sha256[65];
} DbChunk;
typedef struct {
    char id[65], name[260], sha256[65];
    uint64_t size;
    size_t chunk_count;
    char (*chunk_hashes)[65];
} DbManifest;
typedef struct {
    DbPeer peers[DB_PEER_CAP];
    size_t count;
    CRITICAL_SECTION lock;
} DbPeerTable;
typedef struct {
    DbManifest manifest;
    int used;
} DbStoredFile;
typedef struct {
    char file_id[65];
    uint32_t index;
    uint8_t *data;
    size_t size;
    char sha256[65];
} DbLocalChunk;
typedef struct {
    int used;
    char file_id[65];
    uint32_t index, total;
    uint8_t transfer_id[16], digest[32], *data, *coverage;
    size_t received;
    ULONGLONG created;
} DbChunkAssembly;
typedef struct {
    int used, complete;
    char file_id[65], source_id[9];
    uint32_t index, total;
    uint8_t transfer_id[16], digest[32], *data, *coverage;
    size_t received;
} DbDownloadSlot;
typedef struct {
    DbTransport *transport;
    DbPeerTable *peers;
    char directory[MAX_PATH], chunk_directory[MAX_PATH];
    DbStoredFile files[DB_FILE_CAP];
    size_t file_count;
    DbLocalChunk *local;
    size_t local_count, local_capacity;
    DbChunkAssembly assemblies[32];
    DbDownloadSlot *downloads;
    volatile LONG download_active, rebalance_active, rebalance_requested, session_reset_pending;
    HANDLE rebalance_thread;
    CRITICAL_SECTION lock;
    CONDITION_VARIABLE changed;
} DbStorage;
typedef struct {
    char text[DB_TEXT_CAP], sender[9], recipient[9];
    uint32_t sequence;
    int private_message;
} DbChatMessage;
typedef struct {
    uint32_t sequence;
    DbChatMessage *message;
    int used;
} DbQueuedMessage;
typedef struct {
    char sender[9];
    DbQueuedMessage items[256];
    uint32_t next_sequence;
    int used, synchronized;
} DbSenderQueue;
typedef void (*DbChatEvent)(void *, const DbChatMessage *);
typedef struct {
    DbTransport *transport;
    DbPeerTable *peers;
    DbChatMessage *history;
    size_t history_count;
    DbSenderQueue *streams;
    DbChatEvent on_message;
    void *event_context;
    CRITICAL_SECTION lock;
    uint32_t next_chat_sequence;
} DbChat;
typedef void (*DbPeerLeft)(void *, const char *);
typedef void (*DbPeerJoined)(void *, const char *);
typedef struct {
    DbTransport *transport;
    DbPeerTable *peers;
    DbPeer self;
    HANDLE thread;
    volatile LONG running;
    unsigned join_ticks, discovery_scans;
    int needs_announce;
    DbPeerLeft on_left;
    DbPeerJoined on_join;
    void *callback_context;
} DbMembership;
int db_transport_open(DbTransport *, const char *, unsigned, const char *);
void db_transport_close(DbTransport *);
int db_transport_register(DbTransport *, uint16_t, DbPacketHandler, void *);
uint32_t db_transport_send(DbTransport *, uint16_t, const void *, size_t,
                           const struct sockaddr_in *, int);
int db_transport_wait(DbTransport *, uint32_t, const struct sockaddr_in *, unsigned);
void db_peers_init(DbPeerTable *);
void db_peers_free(DbPeerTable *);
int db_peer_upsert(DbPeerTable *, const DbPeer *);
int db_peer_remove(DbPeerTable *, const char *);
int db_peer_find(DbPeerTable *, const char *, DbPeer *);
size_t db_peer_snapshot(DbPeerTable *, DbPeer *, size_t, const char *);
int db_peer_touch(DbPeerTable *, const char *);
size_t db_peer_expire(DbPeerTable *, double, char (*)[9], size_t);
int db_membership_start(DbMembership *, DbTransport *, DbPeerTable *, const char *, const char *,
                        unsigned, const struct sockaddr_in *, DbPeerLeft, DbPeerJoined, void *);
void db_membership_halt(DbMembership *);
void db_membership_stop(DbMembership *);
int db_membership_handle(void *, const DbPacket *, const struct sockaddr_in *);
int db_chat_init(DbChat *, DbTransport *, DbPeerTable *, DbChatEvent, void *);
void db_chat_free(DbChat *);
uint32_t db_chat_send(DbChat *, const char *);
uint32_t db_chat_dm(DbChat *, const char *, const char *);
int db_chat_handle(void *, const DbPacket *, const struct sockaddr_in *);
int db_file_split(const char *, DbManifest *, DbChunk **, size_t *);
void db_file_free(DbManifest *, DbChunk *, size_t);
int db_file_join(const DbManifest *, DbChunk *, size_t, const char *);
int db_storage_init(DbStorage *, DbTransport *, DbPeerTable *, const char *);
void db_storage_free(DbStorage *);
void db_storage_wait(DbStorage *);
int db_storage_share(DbStorage *, const char *);
size_t db_storage_files(DbStorage *, DbManifest *, size_t);
int db_storage_download(DbStorage *, const char *, const char *);
void db_storage_rebalance(DbStorage *);
int db_storage_handle(void *, const DbPacket *, const struct sockaddr_in *);
#endif
