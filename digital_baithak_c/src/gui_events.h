static LRESULT CALLBACK gui_window_proc(HWND hwnd, UINT msg, WPARAM wp, LPARAM lp) {
    GuiState *g = (GuiState *)GetWindowLongPtrA(hwnd, GWLP_USERDATA);
    switch (msg) {
    case WM_NCCREATE:
        SetWindowLongPtrA(hwnd, GWLP_USERDATA, (LONG_PTR)((CREATESTRUCTA *)lp)->lpCreateParams);
        return TRUE;
    case WM_CREATE: {
        RECT rc;
        g = (GuiState *)GetWindowLongPtrA(hwnd, GWLP_USERDATA);
        g->window = hwnd;
        g->icon = create_community_icon();
        if (g->icon) {
            SendMessageA(hwnd, WM_SETICON, ICON_BIG, (LPARAM)g->icon);
            SendMessageA(hwnd, WM_SETICON, ICON_SMALL, (LPARAM)g->icon);
        }
        {
            COLORREF caption = RGB(42, 132, 137), caption_text = RGB(245, 250, 247);
            DwmSetWindowAttribute(hwnd, DWMWA_CAPTION_COLOR, &caption, sizeof(caption));
            DwmSetWindowAttribute(hwnd, DWMWA_TEXT_COLOR, &caption_text, sizeof(caption_text));
        }
        g->regular = CreateFontA(17, 0, 0, 0, FW_NORMAL, FALSE, FALSE, FALSE, DEFAULT_CHARSET,
                                 OUT_DEFAULT_PRECIS, CLIP_DEFAULT_PRECIS, CLEARTYPE_QUALITY,
                                 DEFAULT_PITCH | FF_DONTCARE, "Segoe UI");
        g->bold = CreateFontA(20, 0, 0, 0, FW_SEMIBOLD, FALSE, FALSE, FALSE, DEFAULT_CHARSET,
                              OUT_DEFAULT_PRECIS, CLIP_DEFAULT_PRECIS, CLEARTYPE_QUALITY,
                              DEFAULT_PITCH | FF_DONTCARE, "Segoe UI");
        g->small_font = CreateFontA(13, 0, 0, 0, FW_NORMAL, FALSE, FALSE, FALSE, DEFAULT_CHARSET,
                               OUT_DEFAULT_PRECIS, CLIP_DEFAULT_PRECIS, CLEARTYPE_QUALITY,
                               DEFAULT_PITCH | FF_DONTCARE, "Segoe UI");
        edit_brush = CreateSolidBrush(RGB(37, 51, 44));
        g->search = CreateWindowExA(WS_EX_CLIENTEDGE, "EDIT", "",
                                    WS_CHILD | WS_VISIBLE | WS_TABSTOP | ES_AUTOHSCROLL, 20, 132,
                                    210, 29, hwnd, (HMENU)ID_SEARCH, GetModuleHandleA(NULL), NULL);
        SendMessageA(g->search, EM_SETCUEBANNER, TRUE, (LPARAM)L"Search people by name");
        g->entry = CreateWindowExA(WS_EX_CLIENTEDGE, "EDIT", "",
                                   WS_CHILD | WS_VISIBLE | WS_TABSTOP | ES_AUTOHSCROLL, 0, 0, 0, 0,
                                   hwnd, (HMENU)ID_ENTRY, GetModuleHandleA(NULL), NULL);
        g->send =
            CreateWindowExA(0, "BUTTON", "Send", WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_OWNERDRAW,
                            0, 0, 0, 0, hwnd, (HMENU)ID_SEND, GetModuleHandleA(NULL), NULL);
        g->share = CreateWindowExA(0, "BUTTON", "Share file",
                                   WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_OWNERDRAW, 0, 0, 0, 0,
                                   hwnd, (HMENU)ID_SHARE, GetModuleHandleA(NULL), NULL);
        g->files =
            CreateWindowExA(0, "BUTTON", "Files", WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_OWNERDRAW,
                            0, 0, 0, 0, hwnd, (HMENU)ID_FILES, GetModuleHandleA(NULL), NULL);
        SendMessageA(g->entry, WM_SETFONT, (WPARAM)g->regular, TRUE);
        SendMessageA(g->search, WM_SETFONT, (WPARAM)g->small_font, TRUE);
        old_entry_proc = (WNDPROC)SetWindowLongPtrA(g->entry, GWLP_WNDPROC, (LONG_PTR)entry_proc);
        DragAcceptFiles(hwnd, TRUE);
        SetTimer(hwnd, 1, TICK_MS, NULL);
        SetTimer(hwnd, 2, 500, NULL);
        GetClientRect(hwnd, &rc);
        layout_controls(g, rc.right, rc.bottom);
        return 0;
    }
    case WM_PAINT:
        if (g) {
            PAINTSTRUCT ps;
            HDC dc = BeginPaint(hwnd, &ps);
            draw_all(g, dc);
            EndPaint(hwnd, &ps);
        }
        return 0;
    case WM_SIZE:
        if (g) {
            layout_controls(g, LOWORD(lp), HIWORD(lp));
            InvalidateRect(hwnd, NULL, FALSE);
        }
        return 0;
    case WM_TIMER:
        if (g) {
            if (wp == 1) {
                g->phase++;
                InvalidateRect(hwnd, NULL, FALSE);
            } else
                update_online(g);
        }
        return 0;
    case WM_CTLCOLOREDIT:
        if (g) {
            SetTextColor((HDC)wp, C_TEXT);
            SetBkColor((HDC)wp, RGB(37, 51, 44));
            return (LRESULT)edit_brush;
        }
        return 0;
    case WM_COMMAND:
        if (g && HIWORD(wp) == BN_CLICKED) {
            if (LOWORD(wp) == ID_SEND)
                send_entry(g);
            else if (LOWORD(wp) == ID_SHARE)
                share_dialog(g);
            else if (LOWORD(wp) == ID_FILES)
                files_list(g);
            return 0;
        }
        if (g && LOWORD(wp) == ID_SEARCH && HIWORD(wp) == EN_CHANGE) {
            InvalidateRect(hwnd, NULL, FALSE);
            return 0;
        }
        return 0;
    case WM_DROPFILES: {
        HDROP drop = (HDROP)wp;
        UINT count = DragQueryFileA(drop, 0xffffffff, NULL, 0), i;
        char path[MAX_PATH];
        for (i = 0; i < count; i++) {
            if (DragQueryFileA(drop, i, path, MAX_PATH)) {
                if (start_job(g, 1, NULL, path)) {
                    char notice[MAX_PATH + 40];
                    snprintf(notice, sizeof(notice), "Sharing %s…",
                             strrchr(path, '\\') ? strrchr(path, '\\') + 1 : path);
                    feed_add(g, NULL, notice, 1, 0);
                } else
                    feed_add(g, NULL, "Could not start file share.", 1, 0);
            }
        }
        DragFinish(drop);
        return 0;
    }
    case WM_LBUTTONDOWN:
        if (g) {
            int x = LOWORD(lp), y = HIWORD(lp);
            if (x < 250 && y >= 90 && y < 128) {
                g->group_mode = 1;
                g->active_peer[0] = 0;
                InvalidateRect(hwnd, NULL, FALSE);
                return 0;
            }
            if (x < 250 && y >= 194) {
                char query[64] = "";
                size_t i, index = (size_t)(y - 194) / 43, seen = 0;
                GetWindowTextA(g->search, query, sizeof(query));
                for (i = 0; i < g->online_count; i++)
                    if (contains_nocase(g->online[i].name, query)) {
                        if (seen++ == index) {
                            strcpy(g->active_peer, g->online[i].id);
                            g->group_mode = 0;
                            InvalidateRect(hwnd, NULL, FALSE);
                            return 0;
                        }
                    }
            }
        }
        break;
    case WM_DRAWITEM: {
        DRAWITEMSTRUCT *d = (DRAWITEMSTRUCT *)lp;
        const char *label =
            d->CtlID == ID_SEND ? "Send" : (d->CtlID == ID_SHARE ? "Share file" : "Files");
        COLORREF col = d->CtlID == ID_SEND ? RGB(52, 151, 95) : C_PANEL2;
        round_fill(d->hDC, d->rcItem.left, d->rcItem.top, d->rcItem.right - d->rcItem.left,
                   d->rcItem.bottom - d->rcItem.top, 10, col);
        text_out(d->hDC, label, d->rcItem.left, d->rcItem.top, d->rcItem.right - d->rcItem.left,
                 d->rcItem.bottom - d->rcItem.top, C_TEXT, g->small_font,
                 DT_CENTER | DT_VCENTER | DT_SINGLELINE);
        return TRUE;
    }
    case WM_DB_CHAT:
        if (g) {
            GuiLine *l = (GuiLine *)lp;
            if (g->line_count == 256) {
                memmove(g->lines, g->lines + 1, 255 * sizeof(*g->lines));
                g->line_count = 255;
            }
            g->lines[g->line_count++] = *l;
            HeapFree(GetProcessHeap(), 0, l);
            InvalidateRect(hwnd, NULL, FALSE);
        }
        return 0;
    case WM_DB_JOB:
        if (g) {
            char *m = (char *)lp;
            feed_add(g, NULL, m, 1, 0);
            HeapFree(GetProcessHeap(), 0, m);
        }
        return 0;
    case WM_CLOSE:
        if (g && InterlockedCompareExchange(&g->workers, 0, 0) > 0) {
            g->closing = 1;
            feed_add(g, NULL, "Finishing file operation before closing…", 1, 0);
            return 0;
        }
        DestroyWindow(hwnd);
        return 0;
    case WM_DESTROY:
        if (g) {
            KillTimer(hwnd, 1);
            KillTimer(hwnd, 2);
            db_membership_stop(&g->backend.membership);
            db_storage_wait(&g->backend.storage);
            db_transport_close(&g->backend.transport);
            db_storage_free(&g->backend.storage);
            db_chat_free(&g->backend.chat);
            db_peers_free(&g->backend.peers);
            DeleteObject(g->regular);
            DeleteObject(g->bold);
            DeleteObject(g->small_font);
            DeleteObject(edit_brush);
            if (g->icon)
                DestroyIcon(g->icon);
        }
        PostQuitMessage(0);
        return 0;
    }
    return DefWindowProcA(hwnd, msg, wp, lp);
}
