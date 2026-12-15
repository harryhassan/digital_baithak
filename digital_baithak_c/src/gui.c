#include "gui.h"
#include "db.h"
#include <bcrypt.h>
#include <commctrl.h>
#include <commdlg.h>
#include <dwmapi.h>
#include <shellapi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <windows.h>
#include <winsock2.h>

#define WM_DB_CHAT (WM_APP + 1)
#define WM_DB_JOB (WM_APP + 2)
#define ID_ENTRY 101
#define ID_SEARCH 100
#define ID_SEND 102
#define ID_SHARE 103
#define ID_FILES 104
#define TICK_MS 90

typedef struct {
    DbTransport transport;
    DbPeerTable peers;
    DbMembership membership;
    DbChat chat;
    DbStorage storage;
} GuiBackend;
typedef struct GuiState GuiState;
typedef struct {
    int system, private_message;
    char sender[64], recipient[9], text[DB_TEXT_CAP];
} GuiLine;
typedef struct {
    char id[9], name[64];
} GuiOnline;
typedef struct {
    GuiState *state;
    int share;
    char path[MAX_PATH], file_id[65];
} GuiJob;
struct GuiState {
    HWND window, entry, search, send, share, files;
    HICON icon;
    HFONT regular, bold, small_font;
    GuiBackend backend;
    GuiLine lines[256];
    size_t line_count;
    GuiOnline online[DB_PEER_CAP];
    size_t online_count;
    char own_id[9], name[64], active_peer[9];
    unsigned port;
    volatile LONG workers;
    int closing, phase, group_mode;
};

static GuiState app;
static const COLORREF C_BG = RGB(15, 25, 21), C_SIDE = RGB(22, 34, 29), C_PANEL = RGB(29, 44, 37),
                      C_PANEL2 = RGB(37, 54, 46), C_GREEN = RGB(69, 194, 127),
                      C_MINT = RGB(126, 224, 165), C_BLUE = RGB(87, 166, 226),
                      C_TEXT = RGB(233, 239, 232), C_MUTED = RGB(155, 172, 160),
                      C_FIRE = RGB(255, 151, 65);

static void text_out(HDC dc, const char *s, int x, int y, int w, int h, COLORREF color, HFONT font,
                     UINT flags) {
    RECT r = {x, y, x + w, y + h};
    SetBkMode(dc, TRANSPARENT);
    SetTextColor(dc, color);
    HFONT old = (HFONT)SelectObject(dc, font);
    DrawTextA(dc, s, -1, &r, flags | DT_NOPREFIX);
    SelectObject(dc, old);
}
static void rect_fill(HDC dc, int x, int y, int w, int h, COLORREF color) {
    RECT r = {x, y, x + w, y + h};
    HBRUSH b = CreateSolidBrush(color);
    FillRect(dc, &r, b);
    DeleteObject(b);
}
static void round_fill(HDC dc, int x, int y, int w, int h, int radius, COLORREF color) {
    HBRUSH b = CreateSolidBrush(color);
    HPEN p = CreatePen(PS_SOLID, 1, color);
    HGDIOBJ ob = SelectObject(dc, b), op = SelectObject(dc, p);
    RoundRect(dc, x, y, x + w, y + h, radius, radius);
    SelectObject(dc, ob);
    SelectObject(dc, op);
    DeleteObject(b);
    DeleteObject(p);
}
static void circle(HDC dc, int x, int y, int d, COLORREF color) {
    HBRUSH b = CreateSolidBrush(color);
    HPEN p = CreatePen(PS_SOLID, 1, color);
    HGDIOBJ ob = SelectObject(dc, b), op = SelectObject(dc, p);
    Ellipse(dc, x, y, x + d, y + d);
    SelectObject(dc, ob);
    SelectObject(dc, op);
    DeleteObject(b);
    DeleteObject(p);
}
static void line(HDC dc, int x1, int y1, int x2, int y2, COLORREF color, int width) {
    HPEN p = CreatePen(PS_SOLID, width, color);
    HGDIOBJ old = SelectObject(dc, p);
    MoveToEx(dc, x1, y1, NULL);
    LineTo(dc, x2, y2);
    SelectObject(dc, old);
    DeleteObject(p);
}
static void polygon(HDC dc, const POINT *p, int n, COLORREF color) {
    HBRUSH b = CreateSolidBrush(color);
    HPEN pen = CreatePen(PS_SOLID, 1, color);
    HGDIOBJ ob = SelectObject(dc, b), op = SelectObject(dc, pen);
    Polygon(dc, p, n);
    SelectObject(dc, ob);
    SelectObject(dc, op);
    DeleteObject(b);
    DeleteObject(pen);
}

static void feed_add(GuiState *g, const char *sender, const char *message, int system, int dm) {
    GuiLine *l;
    if (g->line_count == 256) {
        memmove(g->lines, g->lines + 1, 255 * sizeof(*g->lines));
        g->line_count = 255;
    }
    l = &g->lines[g->line_count++];
    memset(l, 0, sizeof(*l));
    l->system = system;
    l->private_message = dm;
    if (sender)
        strncpy(l->sender, sender, sizeof(l->sender) - 1);
    if (message)
        strncpy(l->text, message, sizeof(l->text) - 1);
    if (g->window)
        InvalidateRect(g->window, NULL, FALSE);
}
static void chat_event(void *ctx, const DbChatMessage *m) {
    GuiState *g = (GuiState *)ctx;
    GuiLine *l;
    if (!g->window)
        return;
    l = (GuiLine *)HeapAlloc(GetProcessHeap(), HEAP_ZERO_MEMORY, sizeof(*l));
    if (!l)
        return;
    l->private_message = m->private_message;
    strncpy(l->sender, m->sender, sizeof(l->sender) - 1);
    strncpy(l->recipient, m->recipient, sizeof(l->recipient) - 1);
    strncpy(l->text, m->text, sizeof(l->text) - 1);
    if (!PostMessageA(g->window, WM_DB_CHAT, 0, (LPARAM)l))
        HeapFree(GetProcessHeap(), 0, l);
}
static void peer_left(void *ctx, const char *id) {
    GuiState *g = (GuiState *)ctx;
    DbPeer live[DB_PEER_CAP];
    (void)id;
    if (db_peer_snapshot(&g->backend.peers, live, DB_PEER_CAP, NULL) <= 1)
        InterlockedExchange(&g->backend.storage.session_reset_pending, 1);
    db_storage_rebalance(&g->backend.storage);
}
static void peer_joined(void *ctx, const char *id) {
    GuiState *g = (GuiState *)ctx;
    (void)id;
    db_storage_rebalance(&g->backend.storage);
}

static void draw_community_icon(HDC dc, int x, int y, int size) {
    circle(dc, x, y, size, RGB(40, 113, 83));
    circle(dc, x + size / 5, y + size / 6, size / 4, C_MINT);
    circle(dc, x + size / 2, y + size / 10, size / 4, C_BLUE);
    circle(dc, x + size * 3 / 5, y + size / 6, size / 4, RGB(103, 211, 159));
    round_fill(dc, x + size / 10, y + size / 2, size * 8 / 10, size / 3, size / 3,
               RGB(103, 211, 159));
    round_fill(dc, x + size / 3, y + size * 2 / 5, size * 2 / 3, size * 2 / 5, size / 3, C_BLUE);
}
static HICON create_community_icon(void) {
    HDC screen = GetDC(NULL), dc = CreateCompatibleDC(screen), mask_dc = CreateCompatibleDC(screen);
    HBITMAP color = CreateCompatibleBitmap(screen, 32, 32), mask = CreateBitmap(32, 32, 1, 1, NULL);
    HGDIOBJ old_color, old_mask;
    ICONINFO info;
    HICON icon = NULL;
    old_color = SelectObject(dc, color);
    old_mask = SelectObject(mask_dc, mask);
    PatBlt(dc, 0, 0, 32, 32, BLACKNESS);
    draw_community_icon(dc, 0, 0, 32);
    PatBlt(mask_dc, 0, 0, 32, 32, BLACKNESS);
    memset(&info, 0, sizeof(info));
    info.fIcon = TRUE;
    info.hbmColor = color;
    info.hbmMask = mask;
    icon = CreateIconIndirect(&info);
    SelectObject(dc, old_color);
    SelectObject(mask_dc, old_mask);
    DeleteObject(color);
    DeleteObject(mask);
    DeleteDC(dc);
    DeleteDC(mask_dc);
    ReleaseDC(NULL, screen);
    return icon;
}
static void draw_person(HDC dc, int x, int y, COLORREF shirt, int size) {
    int head = size, body = size * 2;
    circle(dc, x - head / 2, y - head * 2, head, RGB(196, 153, 111));
    round_fill(dc, x - body / 2, y - head, body, head * 2, head, shirt);
    line(dc, x - body / 3, y + head / 2, x - body, y + head * 2, RGB(39, 43, 38), size / 3 + 2);
    line(dc, x + body / 3, y + head / 2, x + body, y + head * 2, RGB(39, 43, 38), size / 3 + 2);
}
static void draw_fire(HDC dc, int cx, int cy, int phase) {
    POINT outer[8], middle[7], inner[5];
    int flick = (phase % 7) - 3, k;
    outer[0] = (POINT){cx, cy - 112 - flick};
    outer[1] = (POINT){cx + 20, cy - 76};
    outer[2] = (POINT){cx + 39, cy - 47 + flick};
    outer[3] = (POINT){cx + 30, cy - 20};
    outer[4] = (POINT){cx, cy - 9};
    outer[5] = (POINT){cx - 34, cy - 20};
    outer[6] = (POINT){cx - 40, cy - 49 - flick};
    outer[7] = (POINT){cx - 18, cy - 74};
    middle[0] = (POINT){cx + 2, cy - 89};
    middle[1] = (POINT){cx + 13, cy - 56 - flick};
    middle[2] = (POINT){cx + 25, cy - 33};
    middle[3] = (POINT){cx, cy - 17};
    middle[4] = (POINT){cx - 24, cy - 31};
    middle[5] = (POINT){cx - 10, cy - 56 + flick};
    middle[6] = (POINT){cx - 1, cy - 67};
    inner[0] = (POINT){cx, cy - 57 - flick};
    inner[1] = (POINT){cx + 14, cy - 34};
    inner[2] = (POINT){cx + 7, cy - 22};
    inner[3] = (POINT){cx - 10, cy - 24};
    inner[4] = (POINT){cx - 13, cy - 39};
    polygon(dc, outer, 8, RGB(207, 75, 38));
    polygon(dc, middle, 7, C_FIRE);
    polygon(dc, inner, 5, RGB(255, 218, 133));
    for (k = 0; k < 5; k++) {
        int ex = cx + ((phase * 17 + k * 41) % 95) - 47,
            ey = cy - 30 - ((phase * 11 + k * 19) % 100);
        circle(dc, ex, ey, 3, RGB(235, 149, 72));
    }
}
static void draw_scene(HDC dc, int x, int y, int w, int h, int phase, size_t people) {
    int cx = x + w * 52 / 100, ground = y + h - 37,
        size = people > 40 ? 6 : (people > 18 ? 8 : (people > 10 ? 12 : 18));
    size_t k, back_count = people > 2 ? people / 2 : 0, front_count = people - back_count;
    static const COLORREF clothes[] = {RGB(87, 166, 226),
                                       RGB(65, 143, 101),
                                       RGB(121, 119, 73),
                                       RGB(143, 86, 104),
                                       RGB(77, 112, 145),
                                       RGB(153, 113, 68)};
    rect_fill(dc, x, y, w, h, RGB(24, 38, 32));
    for (k = 0; k < 7; k++)
        line(dc, x, y + h - 135 + (int)k * 20, x + w, y + h - 130 + (int)k * 20,
             RGB(28 + (int)k, 43 + (int)k, 36 + (int)k), 1);
    rect_fill(dc, x, ground, w, h - (ground - y), RGB(25, 31, 27));
    for (k = 0; k < back_count; k++) {
        int px = back_count == 1 ? cx : x + 130 + (int)k * (w - 260) / (int)(back_count - 1);
        draw_person(dc, px, ground - 215, clothes[k % 6], size);
    }
    for (k = 0; k < 6; k++) {
        int tx = x + 30 + (int)k * (w - 55) / 6;
        line(dc, tx, ground, tx - 8, ground - 28, RGB(44, 57, 45), 2);
        line(dc, tx - 8, ground - 18, tx - 22, ground - 29, RGB(44, 57, 45), 2);
        line(dc, tx - 7, ground - 23, tx + 8, ground - 36, RGB(44, 57, 45), 2);
    }
    line(dc, cx - 45, ground - 20, cx + 44, ground - 43, RGB(112, 68, 42), 13);
    line(dc, cx - 43, ground - 43, cx + 44, ground - 18, RGB(135, 83, 48), 13);
    circle(dc, cx - 51, ground - 24, 14, RGB(85, 51, 34));
    circle(dc, cx + 37, ground - 47, 14, RGB(85, 51, 34));
    draw_fire(dc, cx, ground - 50, phase);
    for (k = 0; k < front_count; k++) {
        int px;
        if (front_count == 1)
            px = cx - w / 4;
        else
            px = x + 70 + (int)k * (w - 140) / (int)(front_count - 1);
        int yy = ground - 10 - (abs(px - cx) * 15) / (w / 2 + 1);
        draw_person(dc, px, yy, clothes[(back_count + k) % 6], size);
    }
    text_out(dc, "A little warmth. A lot of good company.", x + 18, y + h - 30, w - 36, 23,
             RGB(205, 194, 163), app.small_font, DT_CENTER | DT_SINGLELINE);
}

static int contains_nocase(const char *text, const char *query) {
    size_t n = strlen(query), i;
    if (!n)
        return 1;
    for (i = 0; text[i]; i++)
        if (!_strnicmp(text + i, query, n))
            return 1;
    return 0;
}
static int line_visible(GuiState *g, const GuiLine *l) {
    if (l->system)
        return 1;
    if (g->group_mode)
        return !l->private_message;
    if (!l->private_message)
        return 0;
    return !_stricmp(l->sender, g->active_peer) || !_stricmp(l->recipient, g->active_peer);
}
static const char *display_name(GuiState *g, const char *id, char fallback[64]) {
    DbPeer peer;
    if (!_stricmp(id, g->own_id))
        return g->name;
    if (db_peer_find(&g->backend.peers, id, &peer)) {
        strncpy(fallback, peer.name, 63);
        fallback[63] = 0;
        return fallback;
    }
    strncpy(fallback, id, 63);
    fallback[63] = 0;
    return fallback;
}
static void draw_scene_ui(GuiState *g, HDC dc, int w, int h) {
    int side = 250, head = 74, bottom = 70, scene_h = 300, scene_y = h - bottom - scene_h;
    size_t i, history[256], history_count = 0, shown = 0;
    char query[64] = "";
    rect_fill(dc, 0, 0, w, h, C_BG);
    rect_fill(dc, 0, 0, side, h, C_SIDE);
    draw_community_icon(dc, 23, 20, 52);
    text_out(dc, "BAITHAK", 86, 25, 145, 25, C_TEXT, g->bold, DT_LEFT | DT_SINGLELINE | DT_VCENTER);
    text_out(dc, "COMMUNITY CHAT", 87, 49, 145, 20, C_MUTED, g->small_font, DT_LEFT | DT_SINGLELINE);
    line(dc, 20, 88, side - 20, 88, RGB(51, 68, 57), 1);
    circle(dc, 26, 100, 10, g->group_mode ? C_GREEN : C_MUTED);
    text_out(dc, "THE FIRESIDE · GROUP", 44, 96, 190, 24, C_TEXT, g->bold, DT_LEFT | DT_SINGLELINE);
    if (g->search)
        GetWindowTextA(g->search, query, sizeof(query));
    text_out(dc, "PEOPLE", 22, 170, 130, 18, C_MUTED, g->small_font, DT_LEFT | DT_SINGLELINE);
    {
        char count[48];
        snprintf(count, sizeof(count), "%zu online", g->online_count + 1);
        text_out(dc, count, side - 95, 170, 73, 18, C_MINT, g->small_font, DT_RIGHT | DT_SINGLELINE);
    }
    for (i = 0; i < g->online_count; i++) {
        if (!contains_nocase(g->online[i].name, query))
            continue;
        {
            int py = 194 + (int)shown * 43;
            char id_label[16];
            snprintf(id_label, sizeof(id_label), "ID %s", g->online[i].id);
            circle(dc, 24, py, 28,
                   (!g->group_mode && !_stricmp(g->active_peer, g->online[i].id))
                       ? C_FIRE
                       : ((i % 2) ? C_BLUE : C_GREEN));
            text_out(dc, g->online[i].name, 61, py + 2, side - 78, 22, C_TEXT, g->regular,
                     DT_LEFT | DT_SINGLELINE | DT_VCENTER);
            text_out(dc, id_label, 61, py + 20, side - 78, 18, C_MUTED, g->small_font,
                     DT_LEFT | DT_SINGLELINE);
        }
        shown++;
    }
    if (!shown)
        text_out(dc, query[0] ? "No matching people" : "Only you, for now", 24, 201, side - 48, 44,
                 C_MUTED, g->small_font, DT_LEFT | DT_WORDBREAK);
    rect_fill(dc, side, 0, w - side, head, RGB(20, 31, 26));
    line(dc, side, head, w, head, RGB(44, 60, 50), 1);
    if (g->group_mode) {
        text_out(dc, "The Fireside", side + 27, 15, 350, 27, C_TEXT, g->bold,
                 DT_LEFT | DT_SINGLELINE);
        text_out(dc, "One community · everyone online can join", side + 28, 43, 480, 20, C_MUTED,
                 g->small_font, DT_LEFT | DT_SINGLELINE);
    } else {
        char fallback[64];
        text_out(dc, display_name(g, g->active_peer, fallback), side + 27, 15, 350, 27, C_TEXT,
                 g->bold, DT_LEFT | DT_SINGLELINE);
        text_out(dc, "Private conversation · only you and this person", side + 28, 43, 500, 20,
                 C_MUTED, g->small_font, DT_LEFT | DT_SINGLELINE);
    }
    {
        int feed_top = head + 15, feed_bottom = scene_y - 10,
            max_lines = (feed_bottom - feed_top) / 54;
        for (i = 0; i < g->line_count; i++)
            if (line_visible(g, &g->lines[i]))
                history[history_count++] = i;
        shown = history_count < (size_t)max_lines ? history_count : (size_t)max_lines;
        for (i = 0; i < shown; i++) {
            GuiLine *l = &g->lines[history[history_count - shown + i]];
            int py = feed_top + (int)i * 54;
            if (l->system) {
                text_out(dc, l->text, side + 22, py + 7, w - side - 44, 38, C_MINT, g->small_font,
                         DT_CENTER | DT_VCENTER | DT_WORDBREAK);
                continue;
            }
            round_fill(dc, side + 18, py, w - side - 36, 48, 12,
                       l->private_message ? RGB(43, 56, 75) : C_PANEL);
            text_out(dc, l->private_message ? "PRIVATE" : "GROUP", side + 30, py + 5, 70, 16,
                     l->private_message ? C_BLUE : C_GREEN, g->small_font, DT_LEFT | DT_SINGLELINE);
            {
                char fallback[64];
                text_out(dc, display_name(g, l->sender, fallback), side + 105, py + 5,
                         w - side - 140, 16, C_MUTED, g->small_font, DT_LEFT | DT_SINGLELINE);
            }
            text_out(dc, l->text, side + 30, py + 21, w - side - 60, 23, C_TEXT, g->regular,
                     DT_LEFT | DT_SINGLELINE | DT_END_ELLIPSIS);
        }
    }
    draw_scene(dc, side, scene_y, w - side, scene_h, g->phase,
               g->group_mode ? g->online_count + 1 : 2);
    rect_fill(dc, side, h - bottom, w - side, bottom, RGB(18, 29, 24));
}
static void layout_controls(GuiState *g, int w, int h) {
    int side = 250, entry_x = side + 196, entry_width = w - entry_x - 114;
    if (entry_width < 80)
        entry_width = 80;
    MoveWindow(g->search, 20, 132, 210, 29, TRUE);
    MoveWindow(g->share, side + 18, h - 57, 92, 40, TRUE);
    MoveWindow(g->files, side + 116, h - 57, 72, 40, TRUE);
    MoveWindow(g->entry, entry_x, h - 57, entry_width, 40, TRUE);
    MoveWindow(g->send, w - 102, h - 57, 84, 40, TRUE);
}
static void redraw(GuiState *g) {
    if (g->window)
        InvalidateRect(g->window, NULL, FALSE);
}
static DWORD WINAPI job_thread(void *arg) {
    GuiJob *j = (GuiJob *)arg;
    GuiState *g = j->state;
    int ok;
    if (j->share)
        ok = db_storage_share(&g->backend.storage, j->path);
    else
        ok = db_storage_download(&g->backend.storage, j->file_id, j->path);
    {
        char *result = (char *)HeapAlloc(GetProcessHeap(), HEAP_ZERO_MEMORY, 384);
        if (result) {
            snprintf(result, 384,
                     j->share ? (ok ? "File shared. Others can download it from Files."
                                    : "Sharing failed. Partial local data was cleared; check online peers and retry.")
                              : (ok ? "Downloaded to: %s"
                                    : "Download failed. Check file ID and online replicas."),
                     j->path);
            if (!PostMessageA(g->window, WM_DB_JOB, 0, (LPARAM)result))
                HeapFree(GetProcessHeap(), 0, result);
        }
    }
    HeapFree(GetProcessHeap(), 0, j);
    InterlockedDecrement(&g->workers);
    if (g->closing && InterlockedCompareExchange(&g->workers, 0, 0) == 0)
        PostMessageA(g->window, WM_CLOSE, 0, 0);
    return 0;
}
static int start_job(GuiState *g, int share, const char *id, const char *path) {
    GuiJob *j = (GuiJob *)HeapAlloc(GetProcessHeap(), HEAP_ZERO_MEMORY, sizeof(*j));
    HANDLE thread;
    if (!j)
        return 0;
    j->state = g;
    j->share = share;
    if (id)
        strncpy(j->file_id, id, sizeof(j->file_id) - 1);
    if (path)
        strncpy(j->path, path, sizeof(j->path) - 1);
    InterlockedIncrement(&g->workers);
    thread = CreateThread(NULL, 0, job_thread, j, 0, NULL);
    if (!thread) {
        InterlockedDecrement(&g->workers);
        HeapFree(GetProcessHeap(), 0, j);
        return 0;
    }
    CloseHandle(thread);
    return 1;
}
static void share_dialog(GuiState *g) {
    char path[MAX_PATH] = {0};
    OPENFILENAMEA ofn;
    memset(&ofn, 0, sizeof(ofn));
    ofn.lStructSize = sizeof(ofn);
    ofn.hwndOwner = g->window;
    ofn.lpstrFilter = "All files\0*.*\0";
    ofn.lpstrFile = path;
    ofn.nMaxFile = MAX_PATH;
    ofn.Flags = OFN_FILEMUSTEXIST | OFN_PATHMUSTEXIST | OFN_EXPLORER;
    if (GetOpenFileNameA(&ofn)) {
        if (!start_job(g, 1, NULL, path))
            feed_add(g, NULL, "Could not start file share.", 1, 0);
        else
            feed_add(g, NULL, "Sharing file with online peers…", 1, 0);
    }
}
typedef struct {
    GuiState *gui;
    DbManifest *files;
    size_t count;
    HWND list;
} FilesDialog;
#define ID_FILE_LIST 201
#define ID_FILE_DOWNLOAD 202
#define ID_FILE_CANCEL 203

static LRESULT CALLBACK files_dialog_proc(HWND hwnd, UINT msg, WPARAM wp, LPARAM lp) {
    FilesDialog *state = (FilesDialog *)GetWindowLongPtrA(hwnd, GWLP_USERDATA);
    if (msg == WM_NCCREATE) {
        state = (FilesDialog *)((CREATESTRUCTA *)lp)->lpCreateParams;
        SetWindowLongPtrA(hwnd, GWLP_USERDATA, (LONG_PTR)state);
        return TRUE;
    }
    if (msg == WM_CREATE) {
        size_t i;
        char row[360];
        state = (FilesDialog *)GetWindowLongPtrA(hwnd, GWLP_USERDATA);
        state->list = CreateWindowExA(
            WS_EX_CLIENTEDGE, "LISTBOX", "",
            WS_CHILD | WS_VISIBLE | WS_VSCROLL | WS_TABSTOP | LBS_NOTIFY | LBS_NOINTEGRALHEIGHT, 14,
            14, 430, 260, hwnd, (HMENU)ID_FILE_LIST, GetModuleHandleA(NULL), NULL);
        for (i = 0; i < state->count; i++) {
            snprintf(row, sizeof(row), "%s  (%llu bytes)", state->files[i].name,
                     (unsigned long long)state->files[i].size);
            SendMessageA(state->list, LB_ADDSTRING, 0, (LPARAM)row);
        }
        CreateWindowA("BUTTON", "Download to shared folder", WS_CHILD | WS_VISIBLE | WS_TABSTOP,
                      170, 286, 180, 34, hwnd, (HMENU)ID_FILE_DOWNLOAD, GetModuleHandleA(NULL),
                      NULL);
        CreateWindowA("BUTTON", "Cancel", WS_CHILD | WS_VISIBLE | WS_TABSTOP, 360, 286, 84, 34,
                      hwnd, (HMENU)ID_FILE_CANCEL, GetModuleHandleA(NULL), NULL);
        SendMessageA(state->list, LB_SETCURSEL, 0, 0);
        return 0;
    }
    if (msg == WM_COMMAND && state) {
        if (LOWORD(wp) == ID_FILE_CANCEL) {
            DestroyWindow(hwnd);
            return 0;
        }
        if (LOWORD(wp) == ID_FILE_DOWNLOAD && HIWORD(wp) == BN_CLICKED) {
            LRESULT selected = SendMessageA(state->list, LB_GETCURSEL, 0, 0);
            if (selected != LB_ERR) {
                DbManifest *file = &state->files[selected];
                char path[MAX_PATH], notice[340];
                OPENFILENAMEA ofn;
                int written = snprintf(path, sizeof(path), "%s\\%s",
                                       state->gui->backend.storage.directory, file->name);
                if (written < 0 || (size_t)written >= sizeof(path))
                    strncpy(path, file->name, sizeof(path) - 1);
                path[sizeof(path) - 1] = 0;
                memset(&ofn, 0, sizeof(ofn));
                ofn.lStructSize = sizeof(ofn);
                ofn.hwndOwner = hwnd;
                ofn.lpstrFilter = "All files\0*.*\0";
                ofn.lpstrFile = path;
                ofn.nMaxFile = MAX_PATH;
                ofn.lpstrInitialDir = state->gui->backend.storage.directory;
                ofn.lpstrTitle = "Save downloaded file";
                ofn.Flags =
                    OFN_PATHMUSTEXIST | OFN_OVERWRITEPROMPT | OFN_EXPLORER | OFN_NOCHANGEDIR;
                if (GetSaveFileNameA(&ofn)) {
                    if (start_job(state->gui, 0, file->id, path)) {
                        snprintf(notice, sizeof(notice), "Downloading %s…", file->name);
                        feed_add(state->gui, NULL, notice, 1, 0);
                        DestroyWindow(hwnd);
                    } else
                        feed_add(state->gui, NULL, "Could not start download.", 1, 0);
                }
            }
            return 0;
        }
    }
    if (msg == WM_CLOSE) {
        DestroyWindow(hwnd);
        return 0;
    }
    return DefWindowProcA(hwnd, msg, wp, lp);
}

static void files_list(GuiState *g) {
    DbManifest files[DB_FILE_CAP];
    size_t n = db_storage_files(&g->backend.storage, files, DB_FILE_CAP), i;
    FilesDialog state;
    static ATOM file_class;
    WNDCLASSA wc;
    HWND dialog;
    MSG msg;
    if (!n) {
        feed_add(g, NULL, "No files announced yet. Ask a peer to share one.", 1, 0);
        redraw(g);
        return;
    }
    if (!file_class) {
        memset(&wc, 0, sizeof(wc));
        wc.lpfnWndProc = files_dialog_proc;
        wc.hInstance = GetModuleHandleA(NULL);
        wc.hCursor = LoadCursor(NULL, IDC_ARROW);
        wc.hbrBackground = (HBRUSH)(COLOR_BTNFACE + 1);
        wc.lpszClassName = "DigitalBaithakFilesDialog";
        file_class = RegisterClassA(&wc);
        if (!file_class && GetLastError() != ERROR_CLASS_ALREADY_EXISTS) {
            for (i = 0; i < n; i++)
                free(files[i].chunk_hashes);
            MessageBoxA(g->window, "Could not open files list.", "Files", MB_OK | MB_ICONERROR);
            return;
        }
    }
    state.gui = g;
    state.files = files;
    state.count = n;
    state.list = NULL;
    EnableWindow(g->window, FALSE);
    dialog = CreateWindowExA(WS_EX_DLGMODALFRAME | WS_EX_WINDOWEDGE, "DigitalBaithakFilesDialog",
                             "Shared files", WS_CAPTION | WS_SYSMENU | WS_POPUP | WS_VISIBLE,
                             CW_USEDEFAULT, CW_USEDEFAULT, 474, 365, g->window, NULL,
                             GetModuleHandleA(NULL), &state);
    if (dialog) {
        RECT parent, window;
        GetWindowRect(g->window, &parent);
        GetWindowRect(dialog, &window);
        SetWindowPos(dialog, NULL,
                     parent.left + (parent.right - parent.left - (window.right - window.left)) / 2,
                     parent.top + (parent.bottom - parent.top - (window.bottom - window.top)) / 2,
                     0, 0, SWP_NOSIZE | SWP_NOZORDER);
        while (IsWindow(dialog) && GetMessageA(&msg, NULL, 0, 0) > 0) {
            if (!IsDialogMessageA(dialog, &msg)) {
                TranslateMessage(&msg);
                DispatchMessageA(&msg);
            }
        }
    }
    EnableWindow(g->window, TRUE);
    SetActiveWindow(g->window);
    for (i = 0; i < n; i++)
        free(files[i].chunk_hashes);
}
static void send_entry(GuiState *g) {
    char msg[DB_TEXT_CAP];
    GetWindowTextA(g->entry, msg, sizeof(msg));
    SetWindowTextA(g->entry, "");
    if (!msg[0])
        return;
    if (!strncmp(msg, "/share ", 7)) {
        if (!start_job(g, 1, NULL, msg + 7))
            feed_add(g, NULL, "Could not start file share.", 1, 0);
        return;
    }
    if (!strcmp(msg, "/files")) {
        files_list(g);
        redraw(g);
        return;
    }
    if (!strncmp(msg, "/download ", 10)) {
        char *id = msg + 10, *path = strchr(id, ' ');
        if (!path) {
            feed_add(g, NULL, "Use /download <file-id> <destination-path>.", 1, 0);
            return;
        }
        *path++ = 0;
        if (!start_job(g, 0, id, path))
            feed_add(g, NULL, "Could not start download.", 1, 0);
        return;
    }
    if (msg[0] == '/') {
        feed_add(g, NULL, "Commands: /files, /share <path>, /download <file-id> <path>.", 1, 0);
        return;
    }
    if (g->group_mode) {
        if (db_chat_send(&g->backend.chat, msg)) {
            feed_add(g, g->own_id, msg, 0, 0);
        } else
            feed_add(g, NULL, "No peers online. Message not sent.", 1, 0);
    } else if (db_chat_dm(&g->backend.chat, g->active_peer, msg)) {
        feed_add(g, g->own_id, msg, 0, 1);
        if (g->line_count)
            strncpy(g->lines[g->line_count - 1].recipient, g->active_peer, 8);
    } else
        feed_add(g, NULL, "That person is offline. Message not sent.", 1, 0);
    redraw(g);
}
static WNDPROC old_entry_proc;
static HBRUSH edit_brush;
static LRESULT CALLBACK entry_proc(HWND hwnd, UINT msg, WPARAM wp, LPARAM lp) {
    if (msg == WM_KEYDOWN && wp == VK_RETURN) {
        send_entry(&app);
        return 0;
    }
    return CallWindowProcA(old_entry_proc, hwnd, msg, wp, lp);
}

static void draw_all(GuiState *g, HDC target) {
    RECT r;
    HDC mem;
    HBITMAP bmp, old;
    int w, h;
    GetClientRect(g->window, &r);
    w = r.right;
    h = r.bottom;
    mem = CreateCompatibleDC(target);
    bmp = CreateCompatibleBitmap(target, w, h);
    old = (HBITMAP)SelectObject(mem, bmp);
    draw_scene_ui(g, mem, w, h);
    BitBlt(target, 0, 0, w, h, mem, 0, 0, SRCCOPY);
    SelectObject(mem, old);
    DeleteObject(bmp);
    DeleteDC(mem);
}
static void update_online(GuiState *g) {
    strncpy(g->own_id, g->backend.transport.id, sizeof(g->own_id) - 1);
    DbPeer peers[DB_PEER_CAP];
    GuiOnline next[DB_PEER_CAP];
    size_t n = db_peer_snapshot(&g->backend.peers, peers, DB_PEER_CAP, g->own_id), i, j;
    for (i = 0; i < n; i++) {
        strncpy(next[i].id, peers[i].id, 8);
        next[i].id[8] = 0;
        strncpy(next[i].name, peers[i].name, sizeof(next[i].name) - 1);
        next[i].name[sizeof(next[i].name) - 1] = 0;
        for (j = 0; j < g->online_count; j++)
            if (!_stricmp(g->online[j].id, next[i].id))
                break;
        if (j == g->online_count) {
            char linebuf[160];
            snprintf(linebuf, sizeof(linebuf), "%s joined the community.", next[i].name);
            feed_add(g, NULL, linebuf, 1, 0);
        }
    }
    for (i = 0; i < g->online_count; i++) {
        for (j = 0; j < n; j++)
            if (!_stricmp(g->online[i].id, next[j].id))
                break;
        if (j == n) {
            char linebuf[160];
            snprintf(linebuf, sizeof(linebuf), "%s left the community.", g->online[i].name);
            feed_add(g, NULL, linebuf, 1, 0);
        }
    }
    memcpy(g->online, next, n * sizeof(*next));
    g->online_count = n;
}

#include "gui_events.h"
int db_gui_run(const char *name, const char *host, unsigned port, const char *shared_dir,
               const struct sockaddr_in *bootstrap) {
    WNDCLASSA wc;
    HWND hwnd;
    MSG msg;
    char id[9];
    GuiState *g = &app;
    memset(g, 0, sizeof(*g));
    FreeConsole();
    strcpy(id, "00");
    strncpy(g->own_id, id, sizeof(g->own_id) - 1);
    strncpy(g->name, name, sizeof(g->name) - 1);
    g->port = port;
    g->group_mode = 1;
    if (!db_transport_open(&g->backend.transport, "0.0.0.0", port, id))
        return 1;
    db_peers_init(&g->backend.peers);
    if (!db_storage_init(&g->backend.storage, &g->backend.transport, &g->backend.peers,
                         shared_dir) ||
        !db_chat_init(&g->backend.chat, &g->backend.transport, &g->backend.peers, chat_event, g) ||
        !db_membership_start(&g->backend.membership, &g->backend.transport, &g->backend.peers, name,
                             host, port, bootstrap, peer_left, peer_joined, g)) {
        db_transport_close(&g->backend.transport);
        return 1;
    }
    memset(&wc, 0, sizeof(wc));
    wc.lpfnWndProc = gui_window_proc;
    wc.hInstance = GetModuleHandleA(NULL);
    wc.hCursor = LoadCursor(NULL, IDC_ARROW);
    wc.hbrBackground = CreateSolidBrush(C_BG);
    wc.lpszClassName = "DigitalBaithakWindow";
    RegisterClassA(&wc);
    hwnd = CreateWindowExA(0, wc.lpszClassName, "Digital Baithak · The Fireside",
                           WS_OVERLAPPEDWINDOW | WS_VISIBLE, CW_USEDEFAULT, CW_USEDEFAULT, 1120,
                           780, NULL, NULL, wc.hInstance, g);
    if (!hwnd) {
        db_membership_stop(&g->backend.membership);
        db_storage_wait(&g->backend.storage);
        db_transport_close(&g->backend.transport);
        db_storage_free(&g->backend.storage);
        db_chat_free(&g->backend.chat);
        db_peers_free(&g->backend.peers);
        return 1;
    }
    ShowWindow(hwnd, SW_SHOW);
    UpdateWindow(hwnd);
    while (GetMessageA(&msg, NULL, 0, 0) > 0) {
        TranslateMessage(&msg);
        DispatchMessageA(&msg);
    }
    return (int)msg.wParam;
}
