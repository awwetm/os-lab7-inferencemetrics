#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <psapi.h>

#pragma comment(lib, "Ws2_32.lib")
#pragma comment(lib, "Psapi.lib")

#include "common/protocol.hpp"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

// ---------- Мережеві хелпери (Winsock2) ----------
bool send_all(SOCKET s, const char* buf, int len) {
    while (len > 0) {
        int n = send(s, buf, len, 0);
        if (n == SOCKET_ERROR || n == 0) return false;
        buf += n;
        len -= n;
    }
    return true;
}

enum class RecvStatus { OK, CLOSED, TOO_LONG, ERR };

RecvStatus recv_line(SOCKET s, std::string& carry, std::string& out_line, size_t max_bytes) {
    while (true) {
        size_t nl = carry.find('\n');
        if (nl != std::string::npos) {
            if (nl + 1 > max_bytes) {
                carry.erase(0, nl + 1);
                return RecvStatus::TOO_LONG;
            }
            out_line = proto::strip_cr(carry.substr(0, nl));
            carry.erase(0, nl + 1);
            return RecvStatus::OK;
        }
        if (carry.size() >= max_bytes) {
            carry.clear();
            return RecvStatus::TOO_LONG;
        }
        char buf[1024];
        int n = recv(s, buf, sizeof(buf), 0);
        if (n == 0) return RecvStatus::CLOSED;
        if (n == SOCKET_ERROR) return RecvStatus::ERR;
        carry.append(buf, static_cast<size_t>(n));
    }
}

// ---------- Метрики CPU та RAM сервера (Win32) ----------
double get_server_cpu_ms() {
    FILETIME createT{}, exitT{}, kernelT{}, userT{};
    if (!GetProcessTimes(GetCurrentProcess(), &createT, &exitT, &kernelT, &userT)) {
        return 0.0;
    }
    ULARGE_INTEGER k{}, u{};
    k.LowPart = kernelT.dwLowDateTime;
    k.HighPart = kernelT.dwHighDateTime;
    u.LowPart = userT.dwLowDateTime;
    u.HighPart = userT.dwHighDateTime;
    // FILETIME у 100-наносекундних інтервалах → у мс ділимо на 10000.0
    return static_cast<double>(k.QuadPart + u.QuadPart) / 10000.0;
}

size_t get_server_ram_kb() {
    PROCESS_MEMORY_COUNTERS pmc{};
    if (!GetProcessMemoryInfo(GetCurrentProcess(), &pmc, sizeof(pmc))) {
        return 0;
    }
    return pmc.WorkingSetSize / 1024;
}

// ---------- Керування дочірнім процесом Aggregator (Win32 Pipe) ----------
class AggregatorBridge {
public:
    bool start(const std::wstring& exe_path) {
        SECURITY_ATTRIBUTES sa{};
        sa.nLength = sizeof(sa);
        sa.bInheritHandle = TRUE;

        HANDLE childIn = NULL, parentOut = NULL;
        HANDLE parentIn = NULL, childOut = NULL;

        if (!CreatePipe(&childIn, &parentOut, &sa, 0)) return false;
        if (!CreatePipe(&parentIn, &childOut, &sa, 0)) {
            CloseHandle(childIn);
            CloseHandle(parentOut);
            return false;
        }

        // Батьківські кінці НЕ успадковуються дочірнім процесом
        SetHandleInformation(parentOut, HANDLE_FLAG_INHERIT, 0);
        SetHandleInformation(parentIn, HANDLE_FLAG_INHERIT, 0);

        STARTUPINFOW si{};
        si.cb = sizeof(si);
        si.dwFlags = STARTF_USESTDHANDLES;
        si.hStdInput = childIn;
        si.hStdOutput = childOut;
        si.hStdError = GetStdHandle(STD_ERROR_HANDLE);

        PROCESS_INFORMATION pi{};
        std::wstring cmd = exe_path;
        BOOL ok = CreateProcessW(
            NULL,
            cmd.data(),
            NULL,
            NULL,
            TRUE, // bInheritHandles
            0,
            NULL,
            NULL,
            &si,
            &pi
        );

        // Одразу закриваємо дочірні кінці в батьківському процесі
        CloseHandle(childIn);
        CloseHandle(childOut);

        if (!ok) {
            CloseHandle(parentOut);
            CloseHandle(parentIn);
            return false;
        }

        hWrite_ = parentOut;
        hRead_ = parentIn;
        hProc_ = pi.hProcess;
        hThread_ = pi.hThread;
        pid_ = pi.dwProcessId;
        alive_ = true;
        return true;
    }

    DWORD pid() const { return pid_; }

    // Серіалізований обмін: один запит → одна відповідь
    bool request(const std::string& line, std::string& reply) {
        std::lock_guard<std::mutex> lk(mu_);
        if (!alive_) return false;

        std::string payload = line + "\n";
        const char* p = payload.data();
        DWORD remaining = static_cast<DWORD>(payload.size());
        while (remaining > 0) {
            DWORD written = 0;
            if (!WriteFile(hWrite_, p, remaining, &written, NULL) || written == 0) {
                alive_ = false;
                return false;
            }
            p += written;
            remaining -= written;
        }

        while (true) {
            size_t nl = carry_.find('\n');
            if (nl != std::string::npos) {
                reply = proto::strip_cr(carry_.substr(0, nl));
                carry_.erase(0, nl + 1);
                return true;
            }
            char buf[1024];
            DWORD got = 0;
            if (!ReadFile(hRead_, buf, sizeof(buf), &got, NULL) || got == 0) {
                alive_ = false;
                return false;
            }
            carry_.append(buf, static_cast<size_t>(got));
        }
    }

    void stop() {
        std::string dummy;
        if (alive_) {
            request("END", dummy);
        }
        std::lock_guard<std::mutex> lk(mu_);
        alive_ = false;
        if (hWrite_) { CloseHandle(hWrite_); hWrite_ = NULL; }
        if (hRead_) { CloseHandle(hRead_); hRead_ = NULL; }
        if (hProc_) {
            WaitForSingleObject(hProc_, 3000);
            CloseHandle(hProc_);
            hProc_ = NULL;
        }
        if (hThread_) { CloseHandle(hThread_); hThread_ = NULL; }
    }

    ~AggregatorBridge() { stop(); }

private:
    std::mutex mu_;
    HANDLE hWrite_ = NULL;
    HANDLE hRead_ = NULL;
    HANDLE hProc_ = NULL;
    HANDLE hThread_ = NULL;
    DWORD pid_ = 0;
    std::atomic<bool> alive_{ false };
    std::string carry_;
};

// ---------- Сесія клієнта ----------
struct ClientSession {
    SOCKET sock = INVALID_SOCKET;
    std::mutex write_mu;
    std::string client_id;
    std::string alert_filter; // "", "M1", "M2", "ALL"
    bool connected = true;

    bool send_line(const std::string& line) {
        std::lock_guard<std::mutex> lk(write_mu);
        if (!connected || sock == INVALID_SOCKET) return false;
        std::string msg = line + "\n";
        return send_all(sock, msg.data(), static_cast<int>(msg.size()));
    }
};

// ---------- Глобальний стан сервера ----------
std::mutex g_sessions_mu;
std::vector<std::shared_ptr<ClientSession>> g_sessions;
AggregatorBridge g_aggregator;
std::unique_ptr<proto::JournalLogger> g_logger;
std::atomic<bool> g_running{ true };
SOCKET g_listen_sock = INVALID_SOCKET;

BOOL WINAPI console_ctrl_handler(DWORD ctrl_type) {
    if (ctrl_type == CTRL_C_EVENT || ctrl_type == CTRL_BREAK_EVENT || ctrl_type == CTRL_CLOSE_EVENT) {
        g_running = false;
        if (g_listen_sock != INVALID_SOCKET) {
            closesocket(g_listen_sock);
            g_listen_sock = INVALID_SOCKET;
        }
        return TRUE;
    }
    return FALSE;
}

void broadcast_slow_event(const std::string& obs_id, const std::string& model, const std::string& ms) {
    std::vector<std::shared_ptr<ClientSession>> targets;
    {
        std::lock_guard<std::mutex> lk(g_sessions_mu);
        for (const auto& s : g_sessions) {
            if (s->connected && (s->alert_filter == "ALL" || s->alert_filter == model)) {
                targets.push_back(s);
            }
        }
    }
    std::string evt = "EVT;SLOW;" + obs_id + ";" + model + ";" + ms;
    for (const auto& s : targets) {
        if (s->send_line(evt)) {
            g_logger->log(s->client_id, "EVT;SLOW", "PUSH", obs_id + ":" + model + ":" + ms);
        }
    }
}

void remove_session(const std::shared_ptr<ClientSession>& sess) {
    std::lock_guard<std::mutex> lk(g_sessions_mu);
    sess->connected = false;
    g_sessions.erase(
        std::remove(g_sessions.begin(), g_sessions.end(), sess),
        g_sessions.end()
    );
}

bool is_valid_client_id(const std::string& cid) {
    if (cid == "A" || cid == "B" || cid == "C") return true;
    if (cid.size() >= 2 && cid[0] == 'L') {
        int num = 0;
        if (proto::parse_int_range(cid.substr(1), 1, 10, num)) return true;
    }
    return false;
}

void handle_client(std::shared_ptr<ClientSession> sess) {
    std::string carry;
    std::string line;

    while (g_running) {
        RecvStatus st = recv_line(sess->sock, carry, line, proto::MAX_REQ_BYTES);
        if (st == RecvStatus::TOO_LONG) {
            sess->send_line("RES;0;ERR;BAD_REQUEST");
            g_logger->log(sess->client_id.empty() ? "-" : sess->client_id, "0", "FRAME", "ERR:TOO_LONG");
            continue;
        }
        if (st != RecvStatus::OK) {
            g_logger->log(sess->client_id.empty() ? "-" : sess->client_id, "-", "DISCONNECT", "EOF_OR_ERR");
            break;
        }

        auto parts = proto::split(line, ';');
        if (parts.size() < 4 || parts[0] != "REQ") {
            sess->send_line("RES;0;ERR;BAD_REQUEST");
            continue;
        }

        int req_id = 0;
        if (!proto::parse_positive_int(parts[1], req_id)) {
            sess->send_line("RES;0;ERR;BAD_REQUEST");
            continue;
        }

        const std::string& req_id_str = parts[1];
        const std::string& cid = parts[2];
        const std::string& op = parts[3];

        // ---- HELLO ----
        if (op == "HELLO") {
            if (parts.size() != 4 || !is_valid_client_id(cid)) {
                sess->send_line("RES;" + req_id_str + ";ERR;BAD_REQUEST");
                continue;
            }
            std::lock_guard<std::mutex> lk(g_sessions_mu);
            if (!sess->client_id.empty()) {
                sess->send_line("RES;" + req_id_str + ";ERR;BAD_STATE");
                continue;
            }
            bool duplicate = false;
            for (const auto& s : g_sessions) {
                if (s->connected && s->client_id == cid) {
                    duplicate = true;
                    break;
                }
            }
            if (duplicate) {
                sess->send_line("RES;" + req_id_str + ";ERR;CONFLICT");
                g_logger->log(cid, req_id_str, "HELLO", "ERR:CONFLICT");
                continue;
            }
            sess->client_id = cid;
            sess->send_line("RES;" + req_id_str + ";OK;WELCOME;" + cid);
            g_logger->log(cid, req_id_str, "HELLO", "OK");
            continue;
        }

        // ---- QUIT ----
        if (op == "QUIT") {
            sess->send_line("RES;" + req_id_str + ";OK;BYE");
            g_logger->log(sess->client_id.empty() ? cid : sess->client_id, req_id_str, "QUIT", "OK");
            break;
        }

        // Усі інші команди вимагають попереднього HELLO
        if (sess->client_id.empty() || cid != sess->client_id) {
            sess->send_line("RES;" + req_id_str + ";ERR;BAD_STATE");
            continue;
        }

        // ---- PROBE <token> ----
        if (op == "PROBE") {
            if (parts.size() != 5 || parts[4].empty()) {
                sess->send_line("RES;" + req_id_str + ";ERR;BAD_REQUEST");
                continue;
            }
            std::string agg_reply;
            if (!g_aggregator.request("PROBE;" + parts[4], agg_reply)) {
                sess->send_line("RES;" + req_id_str + ";ERR;HELPER_ERROR");
                g_logger->log(cid, req_id_str, "PROBE", "ERR:HELPER_ERROR");
                continue;
            }
            auto ap = proto::split(agg_reply, ';');
            if (ap.size() == 2 && ap[0] == "ACK" && ap[1] == parts[4]) {
                sess->send_line("RES;" + req_id_str + ";OK;" + parts[4]);
                g_logger->log(cid, req_id_str, "PROBE", "OK:" + parts[4]);
            }
            else {
                sess->send_line("RES;" + req_id_str + ";ERR;HELPER_ERROR");
                g_logger->log(cid, req_id_str, "PROBE", "ERR:BAD_ACK");
            }
            continue;
        }

        // ---- OBS <id> <model> <ms> <tokens> <status> ----
        if (op == "OBS") {
            if (parts.size() != 9 || parts[4].empty()) {
                sess->send_line("RES;" + req_id_str + ";ERR;BAD_REQUEST");
                g_logger->log(cid, req_id_str, "OBS", "ERR:BAD_REQUEST");
                continue;
            }
            const std::string& obs_id = parts[4];
            const std::string& model = parts[5];
            const std::string& ms_str = parts[6];
            const std::string& tok_str = parts[7];
            const std::string& status = parts[8];

            int ms_val = 0, tok_val = 0;
            if (!proto::is_valid_model(model) ||
                !proto::parse_int_range(ms_str, 1, 100000, ms_val) ||
                !proto::parse_int_range(tok_str, 0, 100000, tok_val) ||
                !proto::is_valid_status(status)) {
                sess->send_line("RES;" + req_id_str + ";ERR;BAD_REQUEST");
                g_logger->log(cid, req_id_str, "OBS", "ERR:BAD_REQUEST");
                continue;
            }

            std::string cmd = "OBS;" + obs_id + ";" + model + ";" + ms_str + ";" + tok_str + ";" + status;
            std::string agg_reply;
            if (!g_aggregator.request(cmd, agg_reply)) {
                sess->send_line("RES;" + req_id_str + ";ERR;HELPER_ERROR");
                g_logger->log(cid, req_id_str, "OBS", "ERR:HELPER_ERROR");
                continue;
            }

            auto ap = proto::split(agg_reply, ';');
            if (ap.size() == 2 && ap[0] == "OK") {
                sess->send_line("RES;" + req_id_str + ";OK;" + obs_id);
                g_logger->log(cid, req_id_str, "OBS", "OK:" + obs_id + ":" + ap[1]);
                if (ap[1] == "SLOW") {
                    broadcast_slow_event(obs_id, model, ms_str);
                }
            }
            else if (ap.size() == 2 && ap[0] == "ERR") {
                sess->send_line("RES;" + req_id_str + ";ERR;" + ap[1]);
                g_logger->log(cid, req_id_str, "OBS", "ERR:" + ap[1]);
            }
            else {
                sess->send_line("RES;" + req_id_str + ";ERR;HELPER_ERROR");
                g_logger->log(cid, req_id_str, "OBS", "ERR:HELPER_ERROR");
            }
            continue;
        }

        // ---- STATS <model> ----
        if (op == "STATS") {
            if (parts.size() != 5 || !proto::is_valid_model(parts[4])) {
                sess->send_line("RES;" + req_id_str + ";ERR;BAD_REQUEST");
                g_logger->log(cid, req_id_str, "STATS", "ERR:BAD_REQUEST");
                continue;
            }
            std::string agg_reply;
            if (!g_aggregator.request("STATS;" + parts[4], agg_reply)) {
                sess->send_line("RES;" + req_id_str + ";ERR;HELPER_ERROR");
                g_logger->log(cid, req_id_str, "STATS", "ERR:HELPER_ERROR");
                continue;
            }
            auto ap = proto::split(agg_reply, ';');
            if (ap.size() == 6 && ap[0] == "OK") {
                // OK;total;ok;err;mean_ms;tokens
                std::string res = "RES;" + req_id_str + ";OK;total=" + ap[1] +
                    ";ok=" + ap[2] + ";err=" + ap[3] +
                    ";mean_ms=" + ap[4] + ";tokens=" + ap[5];
                sess->send_line(res);
                g_logger->log(cid, req_id_str, "STATS", "OK:" + parts[4]);
            }
            else {
                sess->send_line("RES;" + req_id_str + ";ERR;HELPER_ERROR");
                g_logger->log(cid, req_id_str, "STATS", "ERR:HELPER_ERROR");
            }
            continue;
        }

        // ---- SUB_ALERT <M1|M2|ALL> ----
        if (op == "SUB_ALERT") {
            if (parts.size() != 5 ||
                (parts[4] != "M1" && parts[4] != "M2" && parts[4] != "ALL")) {
                sess->send_line("RES;" + req_id_str + ";ERR;BAD_REQUEST");
                g_logger->log(cid, req_id_str, "SUB_ALERT", "ERR:BAD_REQUEST");
                continue;
            }
            {
                std::lock_guard<std::mutex> lk(g_sessions_mu);
                sess->alert_filter = parts[4];
            }
            sess->send_line("RES;" + req_id_str + ";OK;SUBSCRIBED;" + parts[4]);
            g_logger->log(cid, req_id_str, "SUB_ALERT", "OK:" + parts[4]);
            continue;
        }

        // ---- SYS_METRICS (діагностика CPU/RAM сервера для T7) ----
        if (op == "SYS_METRICS") {
            std::ostringstream oss;
            oss << "RES;" << req_id_str << ";OK;"
                << std::fixed << std::setprecision(2) << get_server_cpu_ms()
                << ";" << get_server_ram_kb();
            sess->send_line(oss.str());
            continue;
        }

        // ---- Невідома операція ----
        sess->send_line("RES;" + req_id_str + ";ERR;UNKNOWN_OP");
        g_logger->log(cid, req_id_str, op, "ERR:UNKNOWN_OP");
    }

    remove_session(sess);
    shutdown(sess->sock, SD_BOTH);
    closesocket(sess->sock);
}

int main(int argc, char* argv[]) {
    int port = 50707;
    for (int i = 1; i + 1 < argc; ++i) {
        if (std::string(argv[i]) == "--port") {
            port = std::stoi(argv[i + 1]);
        }
    }

    SetConsoleCtrlHandler(console_ctrl_handler, TRUE);

    DWORD my_pid = GetCurrentProcessId();
    g_logger = std::make_unique<proto::JournalLogger>("journal.csv", my_pid, "SERVER");

    WSADATA wsa{};
    int wsa_rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (wsa_rc != 0) {
        std::cerr << "WSAStartup failed: " << wsa_rc << "\n";
        return 1;
    }

    if (!g_aggregator.start(L"aggregator.exe")) {
        std::cerr << "Failed to start aggregator.exe (error " << GetLastError() << ")\n";
        WSACleanup();
        return 1;
    }

    g_listen_sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (g_listen_sock == INVALID_SOCKET) {
        std::cerr << "socket() failed: " << WSAGetLastError() << "\n";
        g_aggregator.stop();
        WSACleanup();
        return 1;
    }

    int opt = 1;
    setsockopt(g_listen_sock, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&opt), sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<u_short>(port));
    if (InetPtonA(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
        std::cerr << "InetPtonA failed\n";
        closesocket(g_listen_sock);
        g_aggregator.stop();
        WSACleanup();
        return 1;
    }

    if (bind(g_listen_sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
        std::cerr << "bind() failed: " << WSAGetLastError() << "\n";
        closesocket(g_listen_sock);
        g_aggregator.stop();
        WSACleanup();
        return 1;
    }

    if (listen(g_listen_sock, SOMAXCONN) == SOCKET_ERROR) {
        std::cerr << "listen() failed: " << WSAGetLastError() << "\n";
        closesocket(g_listen_sock);
        g_aggregator.stop();
        WSACleanup();
        return 1;
    }

    std::cout << "[MetricsServer] PID=" << my_pid
        << " | Aggregator PID=" << g_aggregator.pid()
        << " | Listening on 127.0.0.1:" << port << "\n";
    g_logger->log("-", "-", "START", "SERVER_PID=" + std::to_string(my_pid) + "_AGG_PID=" + std::to_string(g_aggregator.pid()));

    std::vector<std::thread> workers;
    while (g_running) {
        SOCKET client_sock = accept(g_listen_sock, NULL, NULL);
        if (client_sock == INVALID_SOCKET) {
            if (!g_running) break;
            continue;
        }
        auto sess = std::make_shared<ClientSession>();
        sess->sock = client_sock;
        {
            std::lock_guard<std::mutex> lk(g_sessions_mu);
            g_sessions.push_back(sess);
        }
        workers.emplace_back(handle_client, sess);
    }

    {
        std::lock_guard<std::mutex> lk(g_sessions_mu);
        for (auto& s : g_sessions) {
            s->connected = false;
            shutdown(s->sock, SD_BOTH);
            closesocket(s->sock);
        }
    }
    for (auto& t : workers) {
        if (t.joinable()) t.join();
    }

    g_aggregator.stop();
    WSACleanup();
    std::cout << "[MetricsServer] Stopped cleanly.\n";
    return 0;
}