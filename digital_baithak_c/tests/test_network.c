#include "../src/db.h"
#include <assert.h>
#include <string.h>

static volatile LONG delivered;
static volatile LONG departed;
static volatile LONG late_message;
static volatile LONG late_old_message;
static volatile LONG bob_group_reply;
static volatile LONG late_group_deliveries;
static char reordered_messages[8];

static void on_message(void *context, const DbChatMessage *message) {
    int is_late_peer = context != NULL;
    if (!message->private_message && !strcmp(message->text, "ordered message")) {
        InterlockedIncrement(&delivered);
        if (is_late_peer)
            InterlockedIncrement(&late_old_message);
    }
    if (is_late_peer && !message->private_message && !strcmp(message->text, "after late join"))
        InterlockedIncrement(&late_message);
    if (message->private_message && !strcmp(message->text, "secret"))
        InterlockedIncrement(&delivered);
    if (!is_late_peer && !message->private_message && !strcmp(message->text, "Bob reply"))
        InterlockedIncrement(&bob_group_reply);
    if (!is_late_peer && !message->private_message && !strcmp(message->text, "from Cara"))
        InterlockedIncrement(&late_group_deliveries);
    if (!strcmp(message->sender, "FE")) {
        if (!strcmp(message->text, "first"))
            strcat(reordered_messages, "1");
        if (!strcmp(message->text, "second"))
            strcat(reordered_messages, "2");
    }
}

static int inject_chat_packet(DbChat *chat, uint8_t type, const char *payload) {
    DbPacket packet;
    struct sockaddr_in source;
    memset(&packet, 0, sizeof(packet));
    memset(&source, 0, sizeof(source));
    packet.type = type;
    strcpy(packet.sender, "FE");
    packet.payload = (const uint8_t *)payload;
    packet.payload_size = (uint16_t)strlen(payload);
    source.sin_family = AF_INET;
    return db_chat_handle(chat, &packet, &source);
}

static void on_left(void *context, const char *id) {
    (void)context;
    (void)id;
    InterlockedIncrement(&departed);
}

static unsigned port_of(DbTransport *transport) {
    struct sockaddr_in address;
    int size = sizeof(address);
    getsockname(transport->socket, (struct sockaddr *)&address, &size);
    return ntohs(address.sin_port);
}

int main(void) {
    DbTransport alice, bob, late;
    DbPeerTable alice_peers, bob_peers, late_peers;
    DbMembership alice_membership, bob_membership, late_membership;
    DbChat alice_chat, bob_chat, late_chat;
    struct sockaddr_in bootstrap;
    unsigned alice_port, bob_port, late_port;
    unsigned i;
    int late_context = 1;

    assert(db_transport_open(&alice, "127.0.0.1", 0, "01"));
    assert(db_transport_open(&bob, "127.0.0.1", 0, "00"));
    alice_port = port_of(&alice);
    bob_port = port_of(&bob);
    db_peers_init(&alice_peers);
    db_peers_init(&bob_peers);
    assert(db_chat_init(&alice_chat, &alice, &alice_peers, on_message, NULL));
    assert(db_membership_start(&alice_membership, &alice, &alice_peers, "Alice", "127.0.0.1",
                               alice_port, NULL, on_left, NULL, NULL));

    memset(&bootstrap, 0, sizeof(bootstrap));
    bootstrap.sin_family = AF_INET;
    bootstrap.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    bootstrap.sin_port = htons((u_short)alice_port);
    assert(db_chat_init(&bob_chat, &bob, &bob_peers, on_message, NULL));
    assert(db_membership_start(&bob_membership, &bob, &bob_peers, "Bob", "127.0.0.1", bob_port,
                               &bootstrap, on_left, NULL, NULL));

    for (i = 0; i < 100; ++i) {
        DbPeer peer;
        if (db_peer_find(&alice_peers, bob.id, &peer) && db_peer_find(&bob_peers, alice.id, &peer))
            break;
        Sleep(50);
    }
    assert(i < 100);
    assert(strcmp(bob.id, "00") != 0);
    assert(db_chat_send(&alice_chat, "ordered message") != 0);
    for (i = 0; i < 40 && delivered < 1; ++i)
        Sleep(50);
    assert(delivered == 1);
    assert(db_chat_dm(&alice_chat, bob.id, "secret") != 0);
    for (i = 0; i < 40 && delivered < 2; ++i)
        Sleep(50);
    assert(delivered == 2);
    assert(db_chat_send(&bob_chat, "Bob reply") != 0);
    for (i = 0; i < 40 && bob_group_reply < 1; ++i)
        Sleep(50);
    assert(bob_group_reply == 1);

    assert(db_transport_open(&late, "127.0.0.1", 0, "00"));
    late_port = port_of(&late);
    db_peers_init(&late_peers);
    assert(db_chat_init(&late_chat, &late, &late_peers, on_message, &late_context));
    assert(db_membership_start(&late_membership, &late, &late_peers, "Cara", "127.0.0.1", late_port,
                               &bootstrap, on_left, NULL, NULL));
    for (i = 0; i < 100 && late_peers.count < 3; ++i)
        Sleep(50);
    assert(late_peers.count == 3);
    for (i = 0; i < 100; ++i) {
        DbPeer view[DB_PEER_CAP];
        if (db_peer_snapshot(&alice_peers, view, DB_PEER_CAP, NULL) == 3 &&
            db_peer_snapshot(&bob_peers, view, DB_PEER_CAP, NULL) == 3)
            break;
        Sleep(50);
    }
    assert(i < 100);
    assert(strcmp(late.id, "00") != 0 && strcmp(late.id, alice.id) != 0 &&
           strcmp(late.id, bob.id) != 0);
    Sleep(300);

    assert(db_chat_send(&alice_chat, "after late join") != 0);
    for (i = 0; i < 40 && late_message < 1; ++i)
        Sleep(50);
    assert(late_message == 1);
    assert(late_old_message == 0);
    assert(db_chat_send(&late_chat, "from Cara") != 0);
    for (i = 0; i < 40 && late_group_deliveries < 2; ++i)
        Sleep(50);
    assert(late_group_deliveries == 2);

    assert(inject_chat_packet(&late_chat, DB_CHAT_SYNC, "{\"chat_seq\":0}"));
    assert(inject_chat_packet(&late_chat, DB_CHAT_MSG, "{\"chat_seq\":2,\"message\":\"second\"}"));
    assert(reordered_messages[0] == 0);
    assert(inject_chat_packet(&late_chat, DB_CHAT_MSG, "{\"chat_seq\":1,\"message\":\"first\"}"));
    assert(!strcmp(reordered_messages, "12"));
    assert(inject_chat_packet(&late_chat, DB_CHAT_MSG, "{\"chat_seq\":1,\"message\":\"first\"}"));
    assert(!strcmp(reordered_messages, "12"));

    db_membership_stop(&bob_membership);
    for (i = 0; i < 40 && departed < 1; ++i)
        Sleep(50);
    assert(departed >= 1);
    db_membership_stop(&late_membership);
    db_membership_stop(&alice_membership);
    db_transport_close(&late);
    db_transport_close(&bob);
    db_transport_close(&alice);
    db_chat_free(&late_chat);
    db_chat_free(&bob_chat);
    db_chat_free(&alice_chat);
    db_peers_free(&late_peers);
    db_peers_free(&bob_peers);
    db_peers_free(&alice_peers);
    return 0;
}
