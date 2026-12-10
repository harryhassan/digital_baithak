#include "firewall.h"
#include <shellapi.h>
#include <string.h>
#include <windows.h>

static const char *registry_key = "Software\\DigitalBaithak";

static DWORD setup_state(void) {
    HKEY key;
    DWORD state = 0, size = sizeof(state);
    if (RegOpenKeyExA(HKEY_CURRENT_USER, registry_key, 0, KEY_QUERY_VALUE, &key) != ERROR_SUCCESS)
        return 0;
    RegQueryValueExA(key, "FirewallSetup", NULL, NULL, (BYTE *)&state, &size);
    RegCloseKey(key);
    return state;
}

static void save_setup_state(DWORD state) {
    HKEY key;
    if (RegCreateKeyExA(HKEY_CURRENT_USER, registry_key, 0, NULL, 0, KEY_SET_VALUE, NULL, &key,
                        NULL) != ERROR_SUCCESS)
        return;
    RegSetValueExA(key, "FirewallSetup", 0, REG_DWORD, (const BYTE *)&state, sizeof(state));
    RegCloseKey(key);
}

int db_firewall_prepare(int force_prompt) {
    static const char parameters[] =
        "advfirewall firewall add rule name=\"Digital Baithak local UDP\" "
        "dir=in action=allow protocol=UDP localport=9001-9010 "
        "remoteip=localsubnet profile=any enable=yes";
    SHELLEXECUTEINFOA run;
    DWORD state = setup_state(), result = ERROR_GEN_FAILURE;
    if (state == 1)
        return 1;
    if (state == 2 && !force_prompt) {
        MessageBoxA(NULL,
                    "Windows has not allowed local UDP access. Peers cannot connect until you run "
                    "DigitalBaithak.exe --allow-network as an administrator.",
                    "Local network access is disabled", MB_OK | MB_ICONWARNING | MB_SETFOREGROUND);
        return 0;
    }
    if (!force_prompt &&
        MessageBoxA(
            NULL,
            "Digital Baithak needs permission to accept chat traffic from your local network. "
            "Windows will ask once to add a firewall rule for UDP ports 9001-9010, limited to "
            "local networks.",
            "Allow local chat connections?",
            MB_YESNO | MB_ICONQUESTION | MB_SETFOREGROUND) != IDYES) {
        save_setup_state(2);
        return 0;
    }
    memset(&run, 0, sizeof(run));
    run.cbSize = sizeof(run);
    run.fMask = SEE_MASK_NOCLOSEPROCESS;
    run.lpVerb = "runas";
    run.lpFile = "netsh.exe";
    run.lpParameters = parameters;
    run.nShow = SW_HIDE;
    if (ShellExecuteExA(&run) && run.hProcess) {
        if (WaitForSingleObject(run.hProcess, 15000) == WAIT_OBJECT_0)
            GetExitCodeProcess(run.hProcess, &result);
        CloseHandle(run.hProcess);
    }
    save_setup_state(result == 0 ? 1 : 2);
    if (result != 0)
        MessageBoxA(NULL,
                    "Windows did not add the firewall rule. Discovery needs inbound UDP ports "
                    "9001-9010 from your local subnet. "
                    "Run DigitalBaithak.exe --allow-network as an administrator to retry.",
                    "Local network permission not added",
                    MB_OK | MB_ICONWARNING | MB_SETFOREGROUND);
    return result == 0;
}
