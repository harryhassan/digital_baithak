#include "../src/db.h"
#include "../src/sha256.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TEST_PEERS 4
#define TEST_FILES 2
#define TEST_SIZE (2u * 1024u * 1024u)

typedef struct {
    DbTransport transport;
    DbPeerTable peers;
    DbMembership membership;
    DbStorage storage;
} TestPeer;

typedef struct {
    DbStorage *storage;
    char file_id[65];
    char destination[MAX_PATH];
    int result;
    volatile LONG done;
} DownloadWork;

static unsigned port_of(DbTransport *transport) {
    struct sockaddr_in address;
    int size = sizeof(address);
    getsockname(transport->socket, (struct sockaddr *)&address, &size);
    return ntohs(address.sin_port);
}

static void membership_changed(void *context, const char *id) {
    TestPeer *peer = (TestPeer *)context;
    DbPeer live[DB_PEER_CAP];
    (void)id;
    if (db_peer_snapshot(&peer->peers, live, DB_PEER_CAP, NULL) <= 1)
        InterlockedExchange(&peer->storage.session_reset_pending, 1);
    db_storage_rebalance(&peer->storage);
}

static DWORD WINAPI download_thread(void *context) {
    DownloadWork *work = (DownloadWork *)context;
    work->result = db_storage_download(work->storage, work->file_id, work->destination);
    InterlockedExchange(&work->done, 1);
    return 0;
}

static size_t local_count(TestPeer *peer) {
    size_t count;
    EnterCriticalSection(&peer->storage.lock);
    count = peer->storage.local_count;
    LeaveCriticalSection(&peer->storage.lock);
    return count;
}

static size_t providers_for(TestPeer *peer, size_t chunk_count) {
    char providers[TEST_PEERS][9];
    size_t count = 0, i, j;
    for (i = 0; i < chunk_count; ++i) {
        const char *id = peer->storage.downloads[i].source_id;
        if (!id[0])
            continue;
        for (j = 0; j < count; ++j)
            if (!_stricmp(providers[j], id))
                break;
        if (j == count && count < TEST_PEERS)
            strcpy(providers[count++], id);
    }
    return count;
}

int main(void) {
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    TestPeer *peers = (TestPeer *)calloc(TEST_PEERS, sizeof(*peers));
    struct sockaddr_in bootstrap;
    char root[MAX_PATH], sources[TEST_PEERS][TEST_FILES][MAX_PATH], destination[MAX_PATH];
    char file_ids[TEST_PEERS][TEST_FILES][65], chunk_dir[MAX_PATH], pattern[MAX_PATH];
    uint8_t *data = (uint8_t *)malloc(TEST_SIZE);
    DownloadWork work;
    HANDLE worker;
    size_t i, j, k, total_chunks = 0, baseline;
    ULONGLONG download_started, download_ms;
    unsigned port;
    FILE *file;

    assert(peers && data);
    snprintf(root, sizeof(root), "%sdb-transfer-%08lX", getenv("TEMP"),
             (unsigned long)GetTickCount());
    CreateDirectoryA(root, NULL);
    snprintf(destination, sizeof(destination), "%s\\download.bin", root);

    for (i = 0; i < TEST_PEERS; ++i) {
        char id[9];
        snprintf(id, sizeof(id), "%02X", (unsigned)(i + 1));
        assert(db_transport_open(&peers[i].transport, "127.0.0.1", 0, id));
        db_peers_init(&peers[i].peers);
        {
            char peer_dir[MAX_PATH];
            snprintf(peer_dir, sizeof(peer_dir), "%s\\peer%zu", root, i);
            CreateDirectoryA(peer_dir, NULL);
        }
        assert(db_storage_init(&peers[i].storage, &peers[i].transport, &peers[i].peers, root));
    }

    port = port_of(&peers[0].transport);
    assert(db_membership_start(&peers[0].membership, &peers[0].transport, &peers[0].peers, "Owner",
                               "127.0.0.1", port, NULL, membership_changed, membership_changed,
                               &peers[0]));
    memset(&bootstrap, 0, sizeof(bootstrap));
    bootstrap.sin_family = AF_INET;
    bootstrap.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    bootstrap.sin_port = htons((u_short)port);
    for (i = 1; i < TEST_PEERS; ++i)
        assert(db_membership_start(&peers[i].membership, &peers[i].transport, &peers[i].peers,
                                   "Peer", "127.0.0.1", port_of(&peers[i].transport), &bootstrap,
                                   membership_changed, membership_changed, &peers[i]));
    for (i = 0; i < 100 && peers[0].peers.count < TEST_PEERS; ++i)
        Sleep(50);
    assert(peers[0].peers.count == TEST_PEERS);
    for (i = 1; i < TEST_PEERS; ++i) {
        unsigned tries;
        for (tries = 0; tries < 100 && peers[i].peers.count < TEST_PEERS; ++tries)
            Sleep(50);
        assert(peers[i].peers.count == TEST_PEERS);
    }

    for (i = 0; i < TEST_PEERS; ++i) {
        for (j = 0; j < TEST_FILES; ++j) {
            snprintf(sources[i][j], sizeof(sources[i][j]), "%s\\peer%zu_file%zu.bin", root, i, j);
            for (k = 0; k < TEST_SIZE; ++k)
                data[k] = (uint8_t)(k * 29u + i * 37u + j * 11u);
            file = fopen(sources[i][j], "wb");
            assert(file && fwrite(data, 1, TEST_SIZE, file) == TEST_SIZE && fclose(file) == 0);
            assert(db_sha256_file(sources[i][j], file_ids[i][j]));
            assert(db_storage_share(&peers[i].storage, sources[i][j]));
        }
    }
    for (i = 0; i < TEST_PEERS; ++i) {
        unsigned tries;
        for (tries = 0; tries < 100 && peers[i].storage.file_count < TEST_PEERS * TEST_FILES;
             ++tries)
            Sleep(50);
        if (peers[i].storage.file_count != TEST_PEERS * TEST_FILES) {
            size_t f;
            fprintf(stderr, "peer %zu has %zu/%u manifests:\n", i + 1, peers[i].storage.file_count,
                    TEST_PEERS * TEST_FILES);
            for (f = 0; f < peers[i].storage.file_count; ++f)
                fprintf(stderr, "  %s\n", peers[i].storage.files[f].manifest.name);
            for (f = 0; f < TEST_PEERS; ++f)
                fprintf(stderr, "  peer[%zu] id=%s addrport=%u\n", f, peers[i].peers.peers[f].id,
                        ntohs(peers[i].peers.peers[f].address.sin_port));
        }
        assert(peers[i].storage.file_count == TEST_PEERS * TEST_FILES);
    }

    for (i = 0; i < TEST_PEERS; ++i) {
        assert(peers[i].storage.local_count == TEST_FILES * TEST_PEERS * 32 / 2);
        assert(peers[i].storage.local_count < TEST_PEERS * TEST_FILES * 32);
        for (j = 0; j < TEST_PEERS; ++j)
            for (k = 0; k < TEST_FILES; ++k) {
                size_t c, held = 0;
                for (c = 0; c < peers[i].storage.local_count; ++c)
                    if (!strcmp(peers[i].storage.local[c].file_id, file_ids[j][k]))
                        ++held;
                assert(held < 32);
            }
    }
    for (i = 0; i < TEST_PEERS; ++i)
        for (j = 0; j < TEST_FILES; ++j)
            for (k = 0; k < 32; ++k) {
                size_t holder_count = 0, p, c;
                for (p = 0; p < TEST_PEERS; ++p)
                    for (c = 0; c < peers[p].storage.local_count; ++c)
                        if (!strcmp(peers[p].storage.local[c].file_id, file_ids[i][j]) &&
                            peers[p].storage.local[c].index == k)
                            ++holder_count;
                assert(holder_count == 2);
                ++total_chunks;
            }
    assert(total_chunks == TEST_PEERS * TEST_FILES * 32);
    fprintf(stderr, "four peers hold two replicas for all 256 chunks\n");

    snprintf(chunk_dir, sizeof(chunk_dir), "chunks\\peer_04_%lu",
             (unsigned long)GetCurrentProcessId());
    snprintf(pattern, sizeof(pattern), "%s\\*.chunk", chunk_dir);
    {
        WIN32_FIND_DATAA entry;
        HANDLE find = FindFirstFileA(pattern, &entry);
        size_t files = 0;
        assert(find != INVALID_HANDLE_VALUE);
        do {
            ++files;
        } while (FindNextFileA(find, &entry));
        FindClose(find);
        assert(files == peers[3].storage.local_count);
    }
    fprintf(stderr, "chunk cache matches local replica count\n");

    memset(&work, 0, sizeof(work));
    work.storage = &peers[3].storage;
    strcpy(work.file_id, file_ids[0][0]);
    strcpy(work.destination, destination);
    baseline = local_count(&peers[3]);
    download_started = GetTickCount64();
    worker = CreateThread(NULL, 0, download_thread, &work, 0, NULL);
    assert(worker);
    for (i = 0; i < 500 && !InterlockedCompareExchange(&work.done, 0, 0) &&
                local_count(&peers[3]) == baseline;
         ++i)
        Sleep(2);
    assert(InterlockedCompareExchange(&work.done, 0, 0) || local_count(&peers[3]) > baseline);
    fprintf(stderr, "download started; crashing peer 2\n");
    db_membership_halt(&peers[1].membership);
    db_transport_close(&peers[1].transport);
    assert(WaitForSingleObject(worker, 120000) == WAIT_OBJECT_0);
    download_ms = GetTickCount64() - download_started;
    CloseHandle(worker);
    assert(work.result);
    fprintf(stderr,
            "2 MiB download recovered in %llu ms from %zu providers after one peer crashed\n",
            (unsigned long long)download_ms, providers_for(&peers[3], 32));
    assert(providers_for(&peers[3], 32) >= 2);
    file = fopen(destination, "rb");
    assert(file);
    for (k = 0; k < TEST_SIZE; ++k) {
        int actual = fgetc(file);
        if (actual != (int)(uint8_t)(k * 29u))
            fprintf(stderr, "bad output byte at %zu: %d\n", k, actual);
        assert(actual == (int)(uint8_t)(k * 29u));
    }
    assert(fclose(file) == 0);

    for (i = 0; i < 600; ++i) {
        DbPeer peer;
        int remaining = 0;
        for (j = 0; j < TEST_PEERS; ++j)
            if (j != 1 && db_peer_find(&peers[j].peers, peers[1].transport.id, &peer))
                remaining = 1;
        if (!remaining)
            break;
        Sleep(20);
    }
    assert(i < 600);
    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1)
            db_storage_wait(&peers[i].storage);
    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1)
            for (j = 0; j < TEST_FILES; ++j)
                for (k = 0; k < 32; ++k) {
                    size_t holder_count = 0, p, c;
                    for (p = 0; p < TEST_PEERS; ++p)
                        if (p != 1)
                            for (c = 0; c < peers[p].storage.local_count; ++c)
                                if (!strcmp(peers[p].storage.local[c].file_id, file_ids[i][j]) &&
                                    peers[p].storage.local[c].index == k)
                                    ++holder_count;
                    assert(holder_count == 2);
                }
    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1)
            for (j = 0; j < TEST_PEERS; ++j)
                for (k = 0; k < TEST_FILES; ++k) {
                    size_t held = 0, c;
                    for (c = 0; c < peers[i].storage.local_count; ++c)
                        if (!strcmp(peers[i].storage.local[c].file_id, file_ids[j][k]))
                            ++held;
                    assert(held < 32);
                }
    fprintf(stderr, "three live peers hold two replicas for every tested chunk\n");

    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1)
            db_membership_stop(&peers[i].membership);
    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1) {
            InterlockedExchange(&peers[i].storage.session_reset_pending, 1);
            db_storage_rebalance(&peers[i].storage);
        }
    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1)
            db_storage_wait(&peers[i].storage);
    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1) {
            assert(peers[i].storage.file_count == 0);
            assert(peers[i].storage.local_count == 0);
        }
    for (i = 0; i < TEST_PEERS; ++i)
        if (i != 1)
            db_transport_close(&peers[i].transport);
    for (i = TEST_PEERS; i > 0; --i) {
        size_t index = i - 1;
        db_storage_free(&peers[index].storage);
        db_peers_free(&peers[index].peers);
    }
    for (i = 0; i < TEST_PEERS; ++i) {
        char removed_dir[MAX_PATH];
        snprintf(removed_dir, sizeof(removed_dir), "chunks\\peer_%02zu_%lu", i + 1,
                 (unsigned long)GetCurrentProcessId());
        assert(GetFileAttributesA(removed_dir) == INVALID_FILE_ATTRIBUTES);
    }
    for (i = 0; i < TEST_PEERS; ++i)
        for (j = 0; j < TEST_FILES; ++j)
            DeleteFileA(sources[i][j]);
    DeleteFileA(destination);
    RemoveDirectoryA(root);
    free(data);
    free(peers);
    return 0;
}
