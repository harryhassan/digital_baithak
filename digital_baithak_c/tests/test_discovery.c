#include "../src/db.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>

static unsigned bound_port(DbTransport *transport) {
    struct sockaddr_in address;
    int size = sizeof(address);
    assert(getsockname(transport->socket, (struct sockaddr *)&address, &size) == 0);
    return ntohs(address.sin_port);
}

int main(void) {
    DbTransport first, second;
    DbPeerTable first_peers, second_peers;
    DbMembership first_membership, second_membership;
    struct sockaddr_in first_address, second_address;
    char first_join[160], second_join[160];
    unsigned first_port, second_port, i;
    int connected = 0;

    assert(db_transport_open(&first, "127.0.0.1", 0, "00"));
    assert(db_transport_open(&second, "127.0.0.1", 0, "00"));
    first_port = bound_port(&first);
    second_port = bound_port(&second);
    assert(first_port != second_port);
    db_peers_init(&first_peers);
    db_peers_init(&second_peers);
    assert(db_membership_start(&first_membership, &first, &first_peers, "First", "127.0.0.1",
                               first_port, NULL, NULL, NULL, NULL));
    assert(db_membership_start(&second_membership, &second, &second_peers, "Second", "127.0.0.1",
                               second_port, NULL, NULL, NULL, NULL));

    memset(&first_address, 0, sizeof(first_address));
    first_address.sin_family = AF_INET;
    first_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    first_address.sin_port = htons((u_short)first_port);
    memset(&second_address, 0, sizeof(second_address));
    second_address.sin_family = AF_INET;
    second_address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    second_address.sin_port = htons((u_short)second_port);
    snprintf(first_join, sizeof(first_join),
             "{\"peer_id\":\"00\",\"display_name\":\"First\",\"host\":\"127.0.0.1\",\"port\":%u}",
             first_port);
    snprintf(second_join, sizeof(second_join),
             "{\"peer_id\":\"00\",\"display_name\":\"Second\",\"host\":\"127.0.0.1\",\"port\":%u}",
             second_port);
    assert(db_transport_send(&first, DB_JOIN, first_join, strlen(first_join), &second_address, 1));
    assert(
        db_transport_send(&second, DB_JOIN, second_join, strlen(second_join), &first_address, 1));

    for (i = 0; i < 100; ++i) {
        DbPeer first_view[DB_PEER_CAP], second_view[DB_PEER_CAP];
        size_t first_count = db_peer_snapshot(&first_peers, first_view, DB_PEER_CAP, NULL);
        size_t second_count = db_peer_snapshot(&second_peers, second_view, DB_PEER_CAP, NULL);
        if (strcmp(first.id, "00") && strcmp(second.id, "00") && strcmp(first.id, second.id) &&
            first_count == 2 && second_count == 2) {
            connected = 1;
            break;
        }
        Sleep(50);
    }
    assert(connected);
    assert(
        db_transport_send(&second, DB_JOIN, second_join, strlen(second_join), &first_address, 0));
    assert(
        db_transport_send(&second, DB_JOIN, second_join, strlen(second_join), &first_address, 0));
    Sleep(200);
    {
        DbPeer peers[DB_PEER_CAP];
        assert(db_peer_snapshot(&first_peers, peers, DB_PEER_CAP, NULL) == 2);
        assert(strcmp(first.id, second.id) != 0);
    }

    db_membership_stop(&second_membership);
    db_membership_stop(&first_membership);
    db_transport_close(&second);
    db_transport_close(&first);
    db_peers_free(&second_peers);
    db_peers_free(&first_peers);
    return 0;
}
