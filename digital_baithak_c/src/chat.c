#include "db.h"
#include "json.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void add_history(DbChat *chat, const DbChatMessage *message) {
    if (chat->history_count < 1024) chat->history[chat->history_count++] = *message;
    else {
        memmove(chat->history, chat->history + 1, 1023 * sizeof(*chat->history));
        chat->history[1023] = *message;
    }
}

static DbSenderQueue *stream_for(DbChat *chat, const char *id) {
    size_t i, free_slot = DB_PEER_CAP;
    for (i = 0; i < DB_PEER_CAP; ++i) {
        if (chat->streams[i].used && !_stricmp(chat->streams[i].sender, id))
            return &chat->streams[i];
        if (!chat->streams[i].used && free_slot == DB_PEER_CAP) free_slot = i;
    }
    if (free_slot == DB_PEER_CAP) return NULL;
    memset(&chat->streams[free_slot], 0, sizeof(chat->streams[free_slot]));
    strncpy(chat->streams[free_slot].sender, id, 8);
    chat->streams[free_slot].used = 1;
    return &chat->streams[free_slot];
}

int db_chat_init(DbChat *chat, DbTransport *transport, DbPeerTable *peers,
    DbChatEvent event, void *context) {
    memset(chat, 0, sizeof(*chat));
    chat->history = (DbChatMessage *)calloc(1024, sizeof(*chat->history));
    chat->streams = (DbSenderQueue *)calloc(DB_PEER_CAP, sizeof(*chat->streams));
    if (!chat->history || !chat->streams) {
        free(chat->history); free(chat->streams);
        return 0;
    }
    chat->transport = transport; chat->peers = peers;
    chat->on_message = event; chat->event_context = context;
    chat->next_chat_sequence = 1;
    InitializeCriticalSection(&chat->lock);
    return db_transport_register(transport, DB_CHAT_MSG, db_chat_handle, chat) &&
        db_transport_register(transport, DB_CHAT_SYNC, db_chat_handle, chat) &&
        db_transport_register(transport, DB_PRIVATE_MSG, db_chat_handle, chat) &&
        db_transport_register(transport, DB_JOIN, db_chat_handle, chat);
}

void db_chat_free(DbChat *chat) {
    size_t i, j;
    if (chat->streams)
        for (i = 0; i < DB_PEER_CAP; ++i)
            for (j = 0; j < 256; ++j) free(chat->streams[i].items[j].message);
    free(chat->streams); free(chat->history);
    chat->streams = NULL; chat->history = NULL;
    DeleteCriticalSection(&chat->lock);
}

static uint32_t send_text(DbChat *chat, uint16_t type, const char *recipient,
    const char *text, const struct sockaddr_in *address, uint32_t order) {
    char quoted_text[DB_TEXT_CAP * 2], quoted_to[64], payload[DB_MAX_DATAGRAM - DB_HEADER_SIZE];
    size_t used;
    if (!db_json_quote(text, quoted_text, sizeof(quoted_text))) return 0;
    if (type == DB_CHAT_MSG)
        used = (size_t)snprintf(payload, sizeof(payload),
            "{\"chat_seq\":%u,\"message\":%s}", order, quoted_text);
    else {
        if (!db_json_quote(recipient, quoted_to, sizeof(quoted_to))) return 0;
        used = (size_t)snprintf(payload, sizeof(payload),
            "{\"to_peer_id\":%s,\"text\":%s}", quoted_to, quoted_text);
    }
    if (used >= sizeof(payload)) return 0;
    return db_transport_send(chat->transport, type, payload, used, address, 1);
}

uint32_t db_chat_send(DbChat *chat, const char *text) {
    DbPeer targets[DB_PEER_CAP];
    size_t i, count;
    uint32_t sequence;
    EnterCriticalSection(&chat->lock);
    sequence = chat->next_chat_sequence++;
    if (!chat->next_chat_sequence) chat->next_chat_sequence = 1;
    LeaveCriticalSection(&chat->lock);
    count = db_peer_snapshot(chat->peers, targets, DB_PEER_CAP, chat->transport->id);
    for (i = 0; i < count; ++i)
        send_text(chat, DB_CHAT_MSG, NULL, text, &targets[i].address, sequence);
    return count ? sequence : 0;
}

uint32_t db_chat_dm(DbChat *chat, const char *id, const char *text) {
    DbPeer peer;
    if (!db_peer_find(chat->peers, id, &peer) || !peer.active) return 0;
    return send_text(chat, DB_PRIVATE_MSG, id, text, &peer.address, 0);
}

static void deliver_one(DbChat *chat, DbChatMessage *message) {
    EnterCriticalSection(&chat->lock);
    add_history(chat, message);
    LeaveCriticalSection(&chat->lock);
    if (chat->on_message) chat->on_message(chat->event_context, message);
}

static void deliver_ready(DbChat *chat, DbSenderQueue *stream) {
    DbChatMessage *ready[256];
    size_t count = 0, i;
    while (count < 256 && stream->items[stream->next_sequence % 256].used &&
        stream->items[stream->next_sequence % 256].sequence == stream->next_sequence) {
        DbQueuedMessage *queued = &stream->items[stream->next_sequence % 256];
        ready[count++] = queued->message;
        queued->message = NULL; queued->used = 0;
        ++stream->next_sequence;
    }
    LeaveCriticalSection(&chat->lock);
    for (i = 0; i < count; ++i) { deliver_one(chat, ready[i]); free(ready[i]); }
}

int db_chat_handle(void *context, const DbPacket *packet, const struct sockaddr_in *from) {
    DbChat *chat = (DbChat *)context;
    char json[DB_MAX_DATAGRAM - DB_HEADER_SIZE + 1], text[DB_TEXT_CAP], to[16], peer_id[16], host[64];
    uint64_t order;
    DbChatMessage message;
    DbSenderQueue *stream;
    DbQueuedMessage *queued;
    if (packet->payload_size >= sizeof(json)) return 0;
    memcpy(json, packet->payload, packet->payload_size);
    json[packet->payload_size] = 0;

    if (packet->type == DB_JOIN) {
        size_t used;
        uint32_t baseline;
        struct sockaddr_in target;
        uint64_t port;
        if (!db_json_string(json, packet->payload_size, "peer_id", peer_id, sizeof(peer_id)) ||
            !db_json_string(json, packet->payload_size, "host", host, sizeof(host)) ||
            !db_json_uint(json, packet->payload_size, "port", &port) || !port || port > 65535)
            return 0;
        if (!_stricmp(peer_id, "00") || !_stricmp(peer_id, chat->transport->id)) return 1;
        EnterCriticalSection(&chat->lock);
        baseline = chat->next_chat_sequence - 1;
        LeaveCriticalSection(&chat->lock);
        memset(&target, 0, sizeof(target));
        target.sin_family = AF_INET; target.sin_addr.s_addr = inet_addr(host);
        target.sin_port = htons((u_short)port);
        used = (size_t)snprintf(json, sizeof(json), "{\"chat_seq\":%u}", baseline);
        return db_transport_send(chat->transport, DB_CHAT_SYNC, json, used, &target, 1) != 0;
    }

    if (packet->type == DB_CHAT_SYNC) {
        DbChatMessage *ready[256];
        size_t count = 0, i;
        if (!db_json_uint(json, packet->payload_size, "chat_seq", &order) || order > 0xffffffffu) return 0;
        EnterCriticalSection(&chat->lock);
        stream = stream_for(chat, packet->sender);
        if (!stream) { LeaveCriticalSection(&chat->lock); return 0; }
        if (stream->synchronized) { LeaveCriticalSection(&chat->lock); return 1; }
        stream->next_sequence = (uint32_t)order + 1;
        if (!stream->next_sequence) stream->next_sequence = 1;
        stream->synchronized = 1;
        for (i = 0; i < 256; ++i) {
            queued = &stream->items[i];
            if (queued->used && queued->sequence < stream->next_sequence) {
                free(queued->message); queued->message = NULL; queued->used = 0;
            }
        }
        while (count < 256 && stream->items[stream->next_sequence % 256].used &&
            stream->items[stream->next_sequence % 256].sequence == stream->next_sequence) {
            queued = &stream->items[stream->next_sequence % 256];
            ready[count++] = queued->message;
            queued->message = NULL; queued->used = 0; ++stream->next_sequence;
        }
        LeaveCriticalSection(&chat->lock);
        for (i = 0; i < count; ++i) { deliver_one(chat, ready[i]); free(ready[i]); }
        return 1;
    }

    memset(&message, 0, sizeof(message));
    strncpy(message.sender, packet->sender, sizeof(message.sender) - 1);
    if (packet->type == DB_CHAT_MSG) {
        if (!db_json_uint(json, packet->payload_size, "chat_seq", &order) ||
            !order || order > 0xffffffffu ||
            !db_json_string(json, packet->payload_size, "message", text, sizeof(text))) return 0;
        message.sequence = (uint32_t)order;
        strncpy(message.text, text, sizeof(message.text) - 1);
        EnterCriticalSection(&chat->lock);
        stream = stream_for(chat, packet->sender);
        if (!stream) { LeaveCriticalSection(&chat->lock); return 0; }
        if (stream->synchronized && message.sequence < stream->next_sequence) {
            LeaveCriticalSection(&chat->lock); return 1;
        }
        if (stream->synchronized && message.sequence - stream->next_sequence >= 256) {
            LeaveCriticalSection(&chat->lock); return 0;
        }
        queued = &stream->items[message.sequence % 256];
        if (queued->used) {
            int duplicate = queued->sequence == message.sequence;
            LeaveCriticalSection(&chat->lock); return duplicate;
        }
        queued->message = (DbChatMessage *)malloc(sizeof(*queued->message));
        if (!queued->message) { LeaveCriticalSection(&chat->lock); return 0; }
        *queued->message = message;
        queued->sequence = message.sequence; queued->used = 1;
        if (!stream->synchronized) { LeaveCriticalSection(&chat->lock); return 1; }
        deliver_ready(chat, stream);
        return 1;
    }
    if (packet->type == DB_PRIVATE_MSG) {
        if (!db_json_string(json, packet->payload_size, "to_peer_id", to, sizeof(to)) ||
            _stricmp(to, chat->transport->id) ||
            !db_json_string(json, packet->payload_size, "text", text, sizeof(text))) return 0;
        message.private_message = 1;
        strncpy(message.recipient, chat->transport->id, sizeof(message.recipient) - 1);
        strncpy(message.text, text, sizeof(message.text) - 1);
        deliver_one(chat, &message);
        return 1;
    }
    (void)from;
    return 0;
}
