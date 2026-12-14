#include "../src/db.h"
#include "../src/sha256.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TEST_SIZE (8u * DB_CHUNK_SIZE)

typedef struct {
    DbTransport transport;
    DbPeerTable peers;
    DbMembership membership;
    DbStorage storage;
} TestPeer;

static unsigned bound_port(DbTransport *transport) {
    struct sockaddr_in address;
    int size = sizeof(address);
    assert(getsockname(transport->socket, (struct sockaddr *)&address, &size) == 0);
    return ntohs(address.sin_port);
}

int main(void) {
    TestPeer peers[2];
    struct sockaddr_in bootstrap;
    char root[MAX_PATH], source[MAX_PATH], destination[MAX_PATH], hash[65], got[65];
    uint8_t *data = (uint8_t *)malloc(TEST_SIZE);
    FILE *file;
    size_t i, chunk, holders;
    unsigned port;

    assert(data);
    snprintf(root, sizeof(root), "%s\\db-two-peer-%08lX", getenv("TEMP"),
             (unsigned long)GetTickCount());
    assert(CreateDirectoryA(root, NULL));
    snprintf(source, sizeof(source), "%s\\shared.bin", root);
    snprintf(destination, sizeof(destination), "%s\\download.bin", root);
    for (i = 0; i < TEST_SIZE; ++i)
        data[i] = (uint8_t)(i * 31u + i / 251u);
    file = fopen(source, "wb");
    assert(file && fwrite(data, 1, TEST_SIZE, file) == TEST_SIZE && fclose(file) == 0);
    assert(db_sha256_file(source, hash));

    assert(db_transport_open(&peers[0].transport, "127.0.0.1", 0, "01"));
    assert(db_transport_open(&peers[1].transport, "127.0.0.1", 0, "00"));
    db_peers_init(&peers[0].peers);
    db_peers_init(&peers[1].peers);
    assert(db_storage_init(&peers[0].storage, &peers[0].transport, &peers[0].peers, root));
    assert(db_storage_init(&peers[1].storage, &peers[1].transport, &peers[1].peers, root));
    port = bound_port(&peers[0].transport);
    assert(db_membership_start(&peers[0].membership, &peers[0].transport, &peers[0].peers,
                               "Owner", "127.0.0.1", port, NULL, NULL, NULL, NULL));
    memset(&bootstrap, 0, sizeof(bootstrap));
    bootstrap.sin_family = AF_INET;
    bootstrap.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    bootstrap.sin_port = htons((u_short)port);
    assert(db_membership_start(&peers[1].membership, &peers[1].transport, &peers[1].peers,
                               "Receiver", "127.0.0.1", bound_port(&peers[1].transport),
                               &bootstrap, NULL, NULL, NULL));

    for (i = 0; i < 100 && peers[0].peers.count < 2; ++i)
        Sleep(50);
    assert(peers[0].peers.count == 2);
    for (i = 0; i < 100 && peers[1].peers.count < 2; ++i)
        Sleep(50);
    assert(peers[1].peers.count == 2);
    assert(db_storage_share(&peers[0].storage, source));
    for (i = 0; i < 100 && peers[1].storage.file_count == 0; ++i)
        Sleep(50);
    assert(peers[1].storage.file_count == 1);
    assert(peers[0].storage.local_count + peers[1].storage.local_count == 8);
    assert(peers[0].storage.local_count < 8 && peers[1].storage.local_count < 8);
    for (chunk = 0; chunk < 8; ++chunk) {
        holders = 0;
        for (i = 0; i < 2; ++i) {
            size_t j;
            for (j = 0; j < peers[i].storage.local_count; ++j)
                if (!strcmp(peers[i].storage.local[j].file_id, hash) &&
                    peers[i].storage.local[j].index == chunk)
                    ++holders;
        }
        assert(holders == 1);
    }
    assert(db_storage_download(&peers[1].storage, hash, destination));
    assert(db_sha256_file(destination, got) && !strcmp(hash, got));

    db_membership_stop(&peers[1].membership);
    db_membership_stop(&peers[0].membership);
    db_storage_wait(&peers[0].storage);
    db_storage_wait(&peers[1].storage);
    db_transport_close(&peers[1].transport);
    db_transport_close(&peers[0].transport);
    db_storage_free(&peers[1].storage);
    db_storage_free(&peers[0].storage);
    db_peers_free(&peers[1].peers);
    db_peers_free(&peers[0].peers);
    DeleteFileA(destination);
    DeleteFileA(source);
    RemoveDirectoryA(root);
    free(data);
    return 0;
}
