#include "name_prompt.h"
#include <string.h>

static HWND entry;
static char *result;
static size_t result_size;
static int accepted;

static LRESULT CALLBACK prompt_proc(HWND window, UINT message, WPARAM wparam, LPARAM lparam) {
    if (message == WM_CREATE) {
        CreateWindowA("STATIC", "Choose the name other people will see:", WS_CHILD | WS_VISIBLE, 18,
                      18, 300, 24, window, NULL, NULL, NULL);
        entry = CreateWindowExA(WS_EX_CLIENTEDGE, "EDIT", "",
                                WS_CHILD | WS_VISIBLE | WS_TABSTOP | ES_AUTOHSCROLL, 18, 48, 300,
                                28, window, (HMENU)1, NULL, NULL);
        CreateWindowA("BUTTON", "Join chat", WS_CHILD | WS_VISIBLE | WS_TABSTOP | BS_DEFPUSHBUTTON,
                      218, 88, 100, 30, window, (HMENU)2, NULL, NULL);
        SetFocus(entry);
        return 0;
    }
    if (message == WM_COMMAND && LOWORD(wparam) == 2) {
        GetWindowTextA(entry, result, (int)result_size);
        if (result[0]) {
            accepted = 1;
            DestroyWindow(window);
        }
        return 0;
    }
    if (message == WM_CLOSE) {
        DestroyWindow(window);
        return 0;
    }
    if (message == WM_DESTROY) {
        PostQuitMessage(0);
        return 0;
    }
    return DefWindowProcA(window, message, wparam, lparam);
}

int db_prompt_name(char *name, size_t capacity) {
    WNDCLASSA wc;
    MSG message;
    HWND window;
    if (!name || capacity < 2)
        return 0;
    memset(&wc, 0, sizeof(wc));
    wc.lpfnWndProc = prompt_proc;
    wc.hInstance = GetModuleHandleA(NULL);
    wc.hCursor = LoadCursor(NULL, IDC_ARROW);
    wc.hbrBackground = (HBRUSH)(COLOR_WINDOW + 1);
    wc.lpszClassName = "DigitalBaithakNamePrompt";
    RegisterClassA(&wc);
    result = name;
    result_size = capacity;
    accepted = 0;
    name[0] = 0;
    window = CreateWindowExA(WS_EX_DLGMODALFRAME, wc.lpszClassName, "Join Digital Baithak",
                             WS_CAPTION | WS_SYSMENU, CW_USEDEFAULT, CW_USEDEFAULT, 350, 165, NULL,
                             NULL, wc.hInstance, NULL);
    if (!window)
        return 0;
    ShowWindow(window, SW_SHOW);
    UpdateWindow(window);
    while (GetMessageA(&message, NULL, 0, 0) > 0) {
        if (!IsDialogMessageA(window, &message)) {
            TranslateMessage(&message);
            DispatchMessageA(&message);
        }
    }
    return accepted;
}
