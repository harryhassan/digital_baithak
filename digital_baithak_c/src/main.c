#include "db.h"
#include "firewall.h"
#include "gui.h"
#include "json.h"
#include "name_prompt.h"
#include <bcrypt.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <windows.h>
#include <winsock2.h>

typedef struct {
    DbTransport transport;
    DbPeerTable peers;
    DbMembership membership;
    DbChat chat;
    DbStorage storage;
} DbApp;

static void show_message(void *ctx, const DbChatMessage *m) {
    (void)ctx;
    printf("[%s %s] %s\n", m->private_message ? "DM" : "CHAT", m->sender, m->text);
    fflush(stdout);
}
static void peer_left(void *ctx, const char *id) {
    DbApp *a = (DbApp *)ctx;
    DbPeer live[DB_PEER_CAP];
    printf("Peer left: %s\n", id);
    fflush(stdout);
    if (db_peer_snapshot(&a->peers, live, DB_PEER_CAP, NULL) <= 1)
        InterlockedExchange(&a->storage.session_reset_pending, 1);
    db_storage_rebalance(&a->storage);
}
static void peer_joined(void *ctx, const char *id) {
    DbApp *a = (DbApp *)ctx;
    (void)id;
    db_storage_rebalance(&a->storage);
}
static void use_app_directory(void) {
    char path[MAX_PATH];
    DWORD length = GetModuleFileNameA(NULL, path, MAX_PATH);
    char *slash;
    if (!length || length >= MAX_PATH)
        return;
    slash = strrchr(path, '\\');
    if (!slash)
        slash = strrchr(path, '/');
    if (slash) {
        *slash = 0;
        SetCurrentDirectoryA(path);
    }
}
static void local_address(const struct sockaddr_in *bootstrap, char host[64]) {
    WSADATA w;
    SOCKET probe;
    struct sockaddr_in target, local;
    int size = sizeof(local);
    strcpy(host, "127.0.0.1");
    if (WSAStartup(MAKEWORD(2, 2), &w))
        return;
    probe = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (probe != INVALID_SOCKET) {
        if (bootstrap)
            target = *bootstrap;
        else {
            memset(&target, 0, sizeof(target));
            target.sin_family = AF_INET;
            target.sin_port = htons(53);
            target.sin_addr.s_addr = inet_addr("8.8.8.8");
        }
        if (connect(probe, (struct sockaddr *)&target, sizeof(target)) == 0 &&
            getsockname(probe, (struct sockaddr *)&local, &size) == 0 &&
            local.sin_addr.s_addr != htonl(INADDR_ANY)) {
            strncpy(host, inet_ntoa(local.sin_addr), 63);
            host[63] = 0;
        }
        closesocket(probe);
    }
    WSACleanup();
}

static int parse_bootstrap(const char *s, struct sockaddr_in *a) {
    char copy[128], *colon;
    long p;
    strncpy(copy, s, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = 0;
    colon = strrchr(copy, ':');
    if (!colon)
        return 0;
    *colon++ = 0;
    p = strtol(colon, NULL, 10);
    if (p < 1 || p > 65535)
        return 0;
    memset(a, 0, sizeof(*a));
    a->sin_family = AF_INET;
    a->sin_port = htons((u_short)p);
    a->sin_addr.s_addr = inet_addr(copy);
    return a->sin_addr.s_addr != INADDR_NONE;
}
static void show_peers(DbApp *a) {
    DbPeer peers[DB_PEER_CAP];
    size_t i, n = db_peer_snapshot(&a->peers, peers, DB_PEER_CAP, a->transport.id);
    if (!n) {
        puts("No active peers.");
        return;
    }
    for (i = 0; i < n; i++)
        printf("%s\t%s\t%s:%u\n", peers[i].id, peers[i].name, peers[i].host, peers[i].port);
}
static void show_files(DbApp *a) {
    DbManifest list[DB_FILE_CAP];
    size_t i, n = db_storage_files(&a->storage, list, DB_FILE_CAP);
    if (!n)
        puts("No announced files.");
    for (i = 0; i < n; i++) {
        printf("%s\t%s\t%llu bytes\t%zu chunks\n", list[i].id, list[i].name,
               (unsigned long long)list[i].size, list[i].chunk_count);
        free(list[i].chunk_hashes);
    }
}
static int command(DbApp *a, char *line, unsigned port) {
    char *space, *dest;
    while (*line == ' ')
        line++;
    if (!*line)
        return 1;
    if (!strcmp(line, "/leave"))
        return 0;
    if (!strcmp(line, "/help")) {
        puts("/help /status /peers /share <file> /files /download <file_id> <destination> /dm "
             "<peer_id> <text> /leave; plain text sends ordered group chat");
        return 1;
    }
    if (!strcmp(line, "/peers")) {
        show_peers(a);
        return 1;
    }
    if (!strcmp(line, "/files")) {
        show_files(a);
        return 1;
    }
    if (!strcmp(line, "/status")) {
        DbPeer list[DB_PEER_CAP];
        printf("peer_id=%s udp_port=%u active_peers=%zu chat_messages=%zu announced_files=%zu\n",
               a->transport.id, port,
               db_peer_snapshot(&a->peers, list, DB_PEER_CAP, a->transport.id),
               a->chat.history_count, a->storage.file_count);
        return 1;
    }
    if (!strncmp(line, "/share ", 7)) {
        if (!db_storage_share(&a->storage, line + 7))
            puts("Share failed.");
        return 1;
    }
    if (!strncmp(line, "/download ", 10)) {
        char *id = line + 10;
        space = strchr(id, ' ');
        if (!space) {
            puts("usage: /download <file_id> <destination>");
            return 1;
        }
        *space++ = 0;
        dest = space;
        if (db_storage_download(&a->storage, id, dest))
            printf("Downloaded %s to %s.\n", id, dest);
        else
            puts("Download failed.");
        return 1;
    }
    if (!strncmp(line, "/dm ", 4)) {
        char *id = line + 4;
        space = strchr(id, ' ');
        if (!space) {
            puts("usage: /dm <peer_id> <text>");
            return 1;
        }
        *space++ = 0;
        if (!db_chat_dm(&a->chat, id, space))
            puts("Private message failed.");
        return 1;
    }
    if (*line == '/') {
        printf("Unknown command: %s\n", line);
        return 1;
    }
    if (!db_chat_send(&a->chat, line))
        puts("No active peers.");
    return 1;
}

int main(int argc, char **argv) {
    DbApp app;
    char name[64] = "", shared_dir[MAX_PATH] = "shared", id[9], advertise_host[64];
    unsigned port = 9001;
    int i, keep = 1, cli = 0, force_firewall = 0;
    struct sockaddr_in bootstrap, *boot = NULL;
    memset(&app, 0, sizeof(app));
    for (i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--port") && i + 1 < argc)
            port = (unsigned)strtoul(argv[++i], NULL, 10);
        else if (!strcmp(argv[i], "--name") && i + 1 < argc)
            strncpy(name, argv[++i], sizeof(name) - 1);
        else if (!strcmp(argv[i], "--shared-dir") && i + 1 < argc)
            strncpy(shared_dir, argv[++i], sizeof(shared_dir) - 1);
        else if (!strcmp(argv[i], "--bootstrap") && i + 1 < argc) {
            if (!parse_bootstrap(argv[++i], &bootstrap)) {
                fprintf(stderr, "Invalid bootstrap endpoint.\n");
                return 2;
            }
            boot = &bootstrap;
        } else if (!strcmp(argv[i], "--cli"))
            cli = 1;
        else if (!strcmp(argv[i], "--allow-network"))
            force_firewall = 1;
        else if (!strcmp(argv[i], "--help")) {
            puts("Digital Baithak: [--cli] [--allow-network] --port PORT --name NAME --shared-dir "
                 "PATH [--bootstrap HOST:PORT]");
            return 0;
        } else {
            fprintf(stderr, "Unknown option: %s\n", argv[i]);
            return 2;
        }
    }
    if (port < 1 || port > 65535) {
        fprintf(stderr, "Port must be in 1..65535.\n");
        return 2;
    }
    use_app_directory();
    if (force_firewall) {
        db_firewall_prepare(1);
        return 0;
    }
    db_firewall_prepare(0);
    if (!name[0]) {
        if (cli) {
            printf("Your display name: ");
            if (!fgets(name, sizeof(name), stdin))
                return 1;
            name[strcspn(name, "\r\n")] = 0;
            if (!name[0])
                return 1;
        } else if (!db_prompt_name(name, sizeof(name)))
            return 0;
    }
    local_address(boot, advertise_host);
    if (!cli)
        return db_gui_run(name, advertise_host, port, shared_dir, boot);
    strcpy(id, "00");
    if (!db_transport_open(&app.transport, "0.0.0.0", port, id)) {
        fprintf(stderr, "Could not open UDP transport.\n");
        return 1;
    }
    db_peers_init(&app.peers);
    if (!db_storage_init(&app.storage, &app.transport, &app.peers, shared_dir) ||
        !db_chat_init(&app.chat, &app.transport, &app.peers, show_message, &app) ||
        !db_membership_start(&app.membership, &app.transport, &app.peers, name, advertise_host,
                             port, boot, peer_left, peer_joined, &app)) {
        fprintf(stderr, "Could not start peer modules.\n");
        db_transport_close(&app.transport);
        return 1;
    }
    printf("Digital Baithak C peer %s on UDP %u (%s). Type /help.\n", app.transport.id, port,
           advertise_host);
    {
        char input[DB_TEXT_CAP];
        while (keep && fgets(input, sizeof(input), stdin)) {
            input[strcspn(input, "\r\n")] = 0;
            keep = command(&app, input, port);
        }
    }
    db_membership_stop(&app.membership);
    db_storage_wait(&app.storage);
    db_transport_close(&app.transport);
    db_storage_free(&app.storage);
    db_chat_free(&app.chat);
    db_peers_free(&app.peers);
    return 0;
}
