#include "db.h"
#include "json.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static double seconds_now(void) { return (double)GetTickCount64() / 1000.0; }

void db_peers_init(DbPeerTable *table) {
    memset(table, 0, sizeof(*table));
    InitializeCriticalSection(&table->lock);
}

void db_peers_free(DbPeerTable *table) { DeleteCriticalSection(&table->lock); }

int db_peer_upsert(DbPeerTable *table, const DbPeer *peer) {
    size_t i;
    EnterCriticalSection(&table->lock);
    for (i = 0; i < table->count; ++i) {
        if (!_stricmp(table->peers[i].id, peer->id)) {
            table->peers[i] = *peer;
            table->peers[i].active = 1;
            table->peers[i].last_seen = seconds_now();
            LeaveCriticalSection(&table->lock);
            return 1;
        }
    }
    if (table->count == DB_PEER_CAP) {
        LeaveCriticalSection(&table->lock);
        return 0;
    }
    table->peers[table->count] = *peer;
    table->peers[table->count].active = 1;
    table->peers[table->count++].last_seen = seconds_now();
    LeaveCriticalSection(&table->lock);
    return 1;
}

int db_peer_remove(DbPeerTable *table, const char *id) {
    size_t i;
    EnterCriticalSection(&table->lock);
    for (i = 0; i < table->count; ++i) {
        if (!_stricmp(table->peers[i].id, id)) {
            table->peers[i] = table->peers[--table->count];
            LeaveCriticalSection(&table->lock);
            return 1;
        }
    }
    LeaveCriticalSection(&table->lock);
    return 0;
}

int db_peer_find(DbPeerTable *table, const char *id, DbPeer *out) {
    size_t i;
    int found = 0;
    EnterCriticalSection(&table->lock);
    for (i = 0; i < table->count; ++i) {
        if (!_stricmp(table->peers[i].id, id)) {
            *out = table->peers[i];
            found = 1;
            break;
        }
    }
    LeaveCriticalSection(&table->lock);
    return found;
}

size_t db_peer_snapshot(DbPeerTable *table, DbPeer *out, size_t cap, const char *exclude) {
    size_t i, count = 0;
    EnterCriticalSection(&table->lock);
    for (i = 0; i < table->count && count < cap; ++i)
        if (table->peers[i].active && (!exclude || _stricmp(table->peers[i].id, exclude)))
            out[count++] = table->peers[i];
    LeaveCriticalSection(&table->lock);
    return count;
}

int db_peer_touch(DbPeerTable *table, const char *id) {
    DbPeer peer;
    if (!db_peer_find(table, id, &peer))
        return 0;
    peer.last_seen = seconds_now();
    peer.active = 1;
    return db_peer_upsert(table, &peer);
}

size_t db_peer_expire(DbPeerTable *table, double age, char (*ids)[9], size_t cap) {
    size_t i = 0, count = 0;
    double now = seconds_now();
    EnterCriticalSection(&table->lock);
    while (i < table->count) {
        if (now - table->peers[i].last_seen > age) {
            if (count < cap)
                strcpy(ids[count++], table->peers[i].id);
            table->peers[i] = table->peers[--table->count];
        } else
            ++i;
    }
    LeaveCriticalSection(&table->lock);
    return count;
}

static int is_coordinator(DbMembership *m) {
    DbPeer peers[DB_PEER_CAP];
    size_t i, count = db_peer_snapshot(m->peers, peers, DB_PEER_CAP, NULL);
    unsigned long lowest = strtoul(m->self.id, NULL, 16);
    for (i = 0; i < count; ++i) {
        unsigned long candidate = strtoul(peers[i].id, NULL, 16);
        if (candidate && candidate < lowest)
            lowest = candidate;
    }
    return lowest == strtoul(m->self.id, NULL, 16);
}

static int allocate_peer_id(DbMembership *m, char id[9]) {
    DbPeer peers[DB_PEER_CAP];
    unsigned char used[256] = {0};
    size_t i, count = db_peer_snapshot(m->peers, peers, DB_PEER_CAP, NULL);
    for (i = 0; i < count; ++i)
        used[(unsigned char)strtoul(peers[i].id, NULL, 16)] = 1;
    for (i = 1; i <= 255; ++i) {
        if (!used[i]) {
            snprintf(id, 9, "%02X", (unsigned)i);
            return 1;
        }
    }
    return 0;
}

static void assign_self(DbMembership *m, const char *id) {
    char old_id[9];
    strcpy(old_id, m->self.id);
    if (!_stricmp(old_id, "00"))
        m->needs_announce = 1;
    strcpy(m->self.id, id);
    EnterCriticalSection(&m->transport->lock);
    strcpy(m->transport->id, id);
    LeaveCriticalSection(&m->transport->lock);
    db_peer_remove(m->peers, old_id);
    db_peer_upsert(m->peers, &m->self);
}

static size_t make_peer_join(const DbPeer *peer, char *json, size_t capacity) {
    char id[32], name[160], host[128];
    db_json_quote(peer->id, id, sizeof(id));
    db_json_quote(peer->name, name, sizeof(name));
    db_json_quote(peer->host, host, sizeof(host));
    return (size_t)snprintf(json, capacity,
                            "{\"peer_id\":%s,\"display_name\":%s,\"host\":%s,\"port\":%u}", id,
                            name, host, peer->port);
}

static size_t make_join(DbMembership *m, char *json, size_t capacity) {
    return make_peer_join(&m->self, json, capacity);
}

static void send_join_to_known(DbMembership *m, const DbPeer *peer) {
    DbPeer peers[DB_PEER_CAP];
    char json[512];
    size_t i, count = db_peer_snapshot(m->peers, peers, DB_PEER_CAP, m->self.id);
    size_t size = make_peer_join(peer, json, sizeof(json));
    for (i = 0; i < count; ++i)
        db_transport_send(m->transport, DB_JOIN, json, size, &peers[i].address, 1);
}

static void peer_list_send(DbMembership *m, const struct sockaddr_in *to) {
    DbPeer peers[DB_PEER_CAP];
    size_t count = db_peer_snapshot(m->peers, peers, DB_PEER_CAP, NULL);
    size_t i, used = 10;
    char json[DB_MAX_DATAGRAM - DB_HEADER_SIZE], id[32], name[160], host[128];
    strcpy(json, "{\"peers\":[");
    for (i = 0; i < count; ++i) {
        if (!_stricmp(peers[i].id, m->self.id))
            continue;
        db_json_quote(peers[i].id, id, sizeof(id));
        db_json_quote(peers[i].name, name, sizeof(name));
        db_json_quote(peers[i].host, host, sizeof(host));
        used += (size_t)snprintf(json + used, sizeof(json) - used,
                                 "%s{\"peer_id\":%s,\"display_name\":%s,\"host\":%s,\"port\":%u}",
                                 used > 10 ? "," : "", id, name, host, peers[i].port);
        if (used > sizeof(json) - 256)
            return;
    }
    db_json_quote(m->self.id, id, sizeof(id));
    db_json_quote(m->self.name, name, sizeof(name));
    db_json_quote(m->self.host, host, sizeof(host));
    used += (size_t)snprintf(json + used, sizeof(json) - used,
                             "%s{\"peer_id\":%s,\"display_name\":%s,\"host\":%s,\"port\":%u}]}",
                             used > 10 ? "," : "", id, name, host, m->self.port);
    db_transport_send(m->transport, DB_PEER_LIST, json, used, to, 1);
}

static int receive_join(DbMembership *m, const DbPacket *p, const struct sockaddr_in *from) {
    char id[32], name[64], host[64], json[512];
    uint64_t port;
    DbPeer peer;
    if (!db_json_string((const char *)p->payload, p->payload_size, "peer_id", id, sizeof(id)) ||
        !db_json_string((const char *)p->payload, p->payload_size, "display_name", name,
                        sizeof(name)) ||
        !db_json_uint((const char *)p->payload, p->payload_size, "port", &port) || !port ||
        port > 65535)
        return 0;
    if (!db_json_string((const char *)p->payload, p->payload_size, "host", host, sizeof(host)))
        strncpy(host, inet_ntoa(from->sin_addr), sizeof(host) - 1);
    if (!_stricmp(id, "00")) {
        char assigned[9];
        DbPeer known[DB_PEER_CAP];
        size_t i, known_count = db_peer_snapshot(m->peers, known, DB_PEER_CAP, m->self.id);
        for (i = 0; i < known_count; ++i) {
            if (known[i].address.sin_addr.s_addr == from->sin_addr.s_addr &&
                known[i].address.sin_port == from->sin_port) {
                snprintf(json, sizeof(json), "{\"peer_id\":\"%s\"}", known[i].id);
                db_transport_send(m->transport, DB_ID_ASSIGN, json, strlen(json), from, 1);
                peer_list_send(m, from);
                return 1;
            }
        }
        if (!_stricmp(m->self.id, "00")) {
            unsigned long mine = inet_addr(m->self.host), theirs = from->sin_addr.s_addr;
            unsigned short my_port = m->self.port, their_port = (unsigned short)port;
            if (mine > theirs || (mine == theirs && my_port >= their_port))
                return 1;
            assign_self(m, "01");
        }
        if (!is_coordinator(m) || !allocate_peer_id(m, assigned))
            return 1;
        memset(&peer, 0, sizeof(peer));
        strcpy(peer.id, assigned);
        strncpy(peer.name, name, sizeof(peer.name) - 1);
        peer.address.sin_family = AF_INET;
        peer.address.sin_port = htons((u_short)port);
        peer.address.sin_addr.s_addr = inet_addr(host);
        peer.port = (unsigned short)port;
        strncpy(peer.host, host, sizeof(peer.host) - 1);
        if (!db_peer_upsert(m->peers, &peer))
            return 0;
        if (m->on_join)
            m->on_join(m->callback_context, peer.id);
        snprintf(json, sizeof(json), "{\"peer_id\":\"%s\"}", assigned);
        db_transport_send(m->transport, DB_ID_ASSIGN, json, strlen(json), from, 1);
        peer_list_send(m, from);
        send_join_to_known(m, &peer);
        return 1;
    }
    if (!_stricmp(id, m->self.id))
        return 1;
    if (db_peer_find(m->peers, id, &peer)) {
        peer.address.sin_family = AF_INET;
        peer.address.sin_port = htons((u_short)port);
        peer.address.sin_addr.s_addr = inet_addr(host);
        peer.port = (unsigned short)port;
        strncpy(peer.name, name, sizeof(peer.name) - 1);
        strncpy(peer.host, host, sizeof(peer.host) - 1);
        db_peer_upsert(m->peers, &peer);
        peer_list_send(m, from);
        return 1;
    }
    memset(&peer, 0, sizeof(peer));
    strncpy(peer.id, id, sizeof(peer.id) - 1);
    strncpy(peer.name, name, sizeof(peer.name) - 1);
    peer.address.sin_family = AF_INET;
    peer.address.sin_port = htons((u_short)port);
    peer.address.sin_addr.s_addr = inet_addr(host);
    peer.port = (unsigned short)port;
    strncpy(peer.host, host, sizeof(peer.host) - 1);
    if (!db_peer_upsert(m->peers, &peer))
        return 0;
    if (m->on_join)
        m->on_join(m->callback_context, peer.id);
    peer_list_send(m, from);
    send_join_to_known(m, &peer);
    return 1;
}

int db_membership_handle(void *ctx, const DbPacket *p, const struct sockaddr_in *from) {
    DbMembership *m = (DbMembership *)ctx;
    char json[DB_MAX_DATAGRAM - DB_HEADER_SIZE + 1];
    if (p->payload_size >= sizeof(json))
        return 0;
    memcpy(json, p->payload, p->payload_size);
    json[p->payload_size] = 0;
    if (p->type == DB_JOIN)
        return receive_join(m, p, from);
    if (p->type == DB_ID_ASSIGN) {
        char id[9];
        if (!db_json_string(json, p->payload_size, "peer_id", id, sizeof(id)))
            return 0;
        assign_self(m, id);
        return 1;
    }
    if (p->type == DB_PEER_LIST) {
        size_t cursor = 0, len;
        const char *item;
        int changed_id = 0;
        while (db_json_array_item(json, p->payload_size, "peers", &cursor, &item, &len)) {
            char object[512], id[32], name[64], host[64];
            uint64_t port;
            DbPeer peer;
            int is_new;
            if (len >= sizeof(object))
                return 0;
            memcpy(object, item, len);
            object[len] = 0;
            if (!db_json_string(object, len, "peer_id", id, sizeof(id)) ||
                !db_json_string(object, len, "display_name", name, sizeof(name)) ||
                !db_json_uint(object, len, "port", &port) || !port || port > 65535 ||
                !db_json_string(object, len, "host", host, sizeof(host)))
                return 0;
            if (!_stricmp(m->self.id, "00") && port == m->self.port &&
                !_stricmp(host, m->self.host)) {
                assign_self(m, id);
                changed_id = 1;
                continue;
            }
            if (!_stricmp(id, m->self.id))
                continue;
            is_new = !db_peer_find(m->peers, id, &peer);
            memset(&peer, 0, sizeof(peer));
            strncpy(peer.id, id, sizeof(peer.id) - 1);
            strncpy(peer.name, name, sizeof(peer.name) - 1);
            strncpy(peer.host, host, sizeof(peer.host) - 1);
            peer.port = (unsigned short)port;
            peer.address.sin_family = AF_INET;
            peer.address.sin_port = htons((u_short)port);
            peer.address.sin_addr.s_addr = inet_addr(host);
            if (!db_peer_upsert(m->peers, &peer))
                return 0;
            if (is_new && m->on_join)
                m->on_join(m->callback_context, id);
        }
        if (m->needs_announce) {
            send_join_to_known(m, &m->self);
            m->needs_announce = 0;
        }
        return 1;
    }
    if (p->type == DB_HEARTBEAT)
        return db_peer_touch(m->peers, p->sender);
    if (p->type == DB_LEAVE) {
        if (db_peer_remove(m->peers, p->sender) && m->on_left)
            m->on_left(m->callback_context, p->sender);
        return 1;
    }
    return 0;
}

static void send_broadcast_join(DbMembership *m) {
    INTERFACE_INFO interfaces[32];
    DWORD received = 0;
    int count = 0, i;
    int scan_unicast = m->discovery_scans < 2;
    if (scan_unicast)
        ++m->discovery_scans;
    if (WSAIoctl(m->transport->socket, SIO_GET_INTERFACE_LIST, NULL, 0, interfaces,
                 sizeof(interfaces), &received, NULL, NULL) != SOCKET_ERROR) {
        count = (int)(received / sizeof(interfaces[0]));
        for (i = 0; i < count; ++i) {
            struct sockaddr_in local = interfaces[i].iiAddress.AddressIn;
            struct sockaddr_in mask = interfaces[i].iiNetmask.AddressIn;
            struct sockaddr_in target;
            DbPeer advertised = m->self;
            char json[512], *local_ip;
            size_t size;
            unsigned port;
            uint32_t ip = local.sin_addr.s_addr;
            uint32_t netmask = mask.sin_addr.s_addr;
            uint32_t ip_host, mask_host, network, broadcast, address;
            if (local.sin_family != AF_INET || ip == htonl(INADDR_ANY) ||
                ip == htonl(INADDR_LOOPBACK) || !netmask || netmask == UINT32_MAX)
                continue;
            local_ip = inet_ntoa(local.sin_addr);
            if (!local_ip)
                continue;
            strncpy(advertised.host, local_ip, sizeof(advertised.host) - 1);
            advertised.host[sizeof(advertised.host) - 1] = 0;
            size = make_peer_join(&advertised, json, sizeof(json));
            memset(&target, 0, sizeof(target));
            target.sin_family = AF_INET;
            target.sin_addr.s_addr = ip | ~netmask;
            for (port = 9001; port <= 9010; ++port) {
                target.sin_port = htons((u_short)port);
                db_transport_send(m->transport, DB_JOIN, json, size, &target, 0);
            }
            /* Some Wi-Fi networks drop broadcasts. Probe small local subnets once. */
            ip_host = ntohl(ip);
            mask_host = ntohl(netmask);
            network = ip_host & mask_host;
            broadcast = network | ~mask_host;
            if (scan_unicast && broadcast > network && broadcast - network <= 513) {
                for (address = network + 1; address < broadcast; ++address) {
                    if (address == ip_host)
                        continue;
                    target.sin_addr.s_addr = htonl(address);
                    for (port = 9001; port <= 9010; ++port) {
                        target.sin_port = htons((u_short)port);
                        db_transport_send(m->transport, DB_JOIN, json, size, &target, 0);
                    }
                }
            }
        }
    }
    if (!count) {
        unsigned port;
        char json[512];
        size_t size = make_join(m, json, sizeof(json));
        struct sockaddr_in target;
        memset(&target, 0, sizeof(target));
        target.sin_family = AF_INET;
        target.sin_addr.s_addr = htonl(INADDR_BROADCAST);
        for (port = 9001; port <= 9010; ++port) {
            target.sin_port = htons((u_short)port);
            db_transport_send(m->transport, DB_JOIN, json, size, &target, 0);
        }
    }
}

static DWORD WINAPI heartbeat_loop(void *ctx) {
    DbMembership *m = (DbMembership *)ctx;
    unsigned tick = 0;
    while (InterlockedCompareExchange(&m->running, 1, 1)) {
        DbPeer peers[DB_PEER_CAP];
        size_t i, count = db_peer_snapshot(m->peers, peers, DB_PEER_CAP, m->self.id);
        for (i = 0; i < count; ++i)
            db_transport_send(m->transport, DB_HEARTBEAT, NULL, 0, &peers[i].address, 0);
        if (++tick == 10) {
            char gone[DB_PEER_CAP][9];
            db_peer_touch(m->peers, m->self.id);
            count = db_peer_expire(m->peers, 6.0, gone, DB_PEER_CAP);
            for (i = 0; i < count; ++i)
                if (m->on_left)
                    m->on_left(m->callback_context, gone[i]);
            tick = 0;
        }
        if (!_stricmp(m->self.id, "00") && ++m->join_ticks % 10 == 0) {
            DbPeer known[DB_PEER_CAP];
            send_broadcast_join(m);
            /* Give simultaneous starters time to see each other's unassigned JOIN. */
            if (m->join_ticks >= 50 && db_peer_snapshot(m->peers, known, DB_PEER_CAP, "00") == 0)
                assign_self(m, "01");
        }
        Sleep(200);
    }
    return 0;
}

int db_membership_start(DbMembership *m, DbTransport *t, DbPeerTable *peers, const char *name,
                        const char *host, unsigned port, const struct sockaddr_in *bootstrap,
                        DbPeerLeft callback, DbPeerJoined joined, void *ctx) {
    struct sockaddr_in bound;
    int len = sizeof(bound);
    char json[512];
    size_t size;
    memset(m, 0, sizeof(*m));
    m->transport = t;
    m->peers = peers;
    m->on_left = callback;
    m->on_join = joined;
    m->callback_context = ctx;
    strncpy(m->self.id, t->id, sizeof(m->self.id) - 1);
    strncpy(m->self.name, name, sizeof(m->self.name) - 1);
    strncpy(m->self.host, host, sizeof(m->self.host) - 1);
    m->self.port = (unsigned short)port;
    getsockname(t->socket, (struct sockaddr *)&bound, &len);
    m->self.address = bound;
    db_peer_upsert(peers, &m->self);
    if (!db_transport_register(t, DB_JOIN, db_membership_handle, m) ||
        !db_transport_register(t, DB_PEER_LIST, db_membership_handle, m) ||
        !db_transport_register(t, DB_HEARTBEAT, db_membership_handle, m) ||
        !db_transport_register(t, DB_LEAVE, db_membership_handle, m) ||
        !db_transport_register(t, DB_ID_ASSIGN, db_membership_handle, m))
        return 0;
    size = make_join(m, json, sizeof(json));
    if (bootstrap)
        db_transport_send(t, DB_JOIN, json, size, bootstrap, 1);
    else if (strcmp(m->self.id, "00"))
        send_broadcast_join(m);
    InterlockedExchange(&m->running, 1);
    m->thread = CreateThread(NULL, 0, heartbeat_loop, m, 0, NULL);
    return m->thread != NULL;
}

void db_membership_halt(DbMembership *m) {
    InterlockedExchange(&m->running, 0);
    if (m->thread) {
        WaitForSingleObject(m->thread, 2500);
        CloseHandle(m->thread);
        m->thread = NULL;
    }
}

void db_membership_stop(DbMembership *m) {
    DbPeer peers[DB_PEER_CAP];
    size_t i, count;
    db_membership_halt(m);
    count = db_peer_snapshot(m->peers, peers, DB_PEER_CAP, m->self.id);
    for (i = 0; i < count; ++i)
        db_transport_send(m->transport, DB_LEAVE, "{\"reason\":\"shutdown\"}", 21,
                          &peers[i].address, 1);
}
