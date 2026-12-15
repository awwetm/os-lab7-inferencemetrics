#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#pragma comment(lib, "Ws2_32.lib")

#include "common/protocol.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

bool send_all(SOCKET s, const char* buf, int len) {
    while (len > 0) {
        int n = send(s, buf, len, 0);
        if (n == SOCKET_ERROR || n == 0) return false;
        buf += n;
        len -= n;
    }
    return true;
}

bool recv_line(SOCKET s, std::string& carry, std::string& out_line) {
    while (true) {
        size_t nl = carry.find('\n');
        if (nl != std::string::npos) {
            out_line = proto::strip_cr(carry.substr(0, nl));
            carry.erase(0, nl + 1);
            return true;
        }
        char buf[1024];
        int n = recv(s, buf, sizeof(buf), 0);
        if (n <= 0) return false;
        carry.append(buf, static_cast<size_t>(n));
    }
}

SOCKET connect_to_server(int port) {
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) return INVALID_SOCKET;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<u_short>(port));
    InetPtonA(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (connect(s, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
        closesocket(s);
        return INVALID_SOCKET;
    }
    return s;
}

// ---------- Інтерактивний режим (--port 50707 --id A) ----------
int run_interactive(int port, const std::string& client_id) {
    SOCKET sock = connect_to_server(port);
    if (sock == INVALID_SOCKET) {
        std::cerr << "Cannot connect to 127.0.0.1:" << port << "\n";
        return 1;
    }

    DWORD my_pid = GetCurrentProcessId();
    std::cout << "[Client " << client_id << "] PID=" << my_pid
        << " | Connected to 127.0.0.1:" << port << "\n";

    std::mutex res_mu;
    std::condition_variable res_cv;
    bool has_res = false;
    std::string last_res;
    std::atomic<bool> alive{ true };

    // Окремий потік читання для асинхронних EVT та відповідей RES
    std::thread reader([&]() {
        std::string carry, line;
        while (alive) {
            if (!recv_line(sock, carry, line)) {
                alive = false;
                res_cv.notify_all();
                std::cout << "\n[Disconnected from server]\n";
                break;
            }
            if (line.rfind("EVT;", 0) == 0) {
                std::cout << "\n[PUSH EVENT] " << line << "\n> " << std::flush;
            }
            else {
                std::lock_guard<std::mutex> lk(res_mu);
                last_res = line;
                has_res = true;
                res_cv.notify_one();
            }
        }
        });

    int req_seq = 1;
    auto send_and_wait = [&](const std::string& op_and_args, std::string& reply) -> bool {
        int id = req_seq++;
        std::string frame = "REQ;" + std::to_string(id) + ";" + client_id + ";" + op_and_args + "\n";
        {
            std::lock_guard<std::mutex> lk(res_mu);
            has_res = false;
        }
        if (!send_all(sock, frame.data(), static_cast<int>(frame.size()))) {
            return false;
        }
        std::unique_lock<std::mutex> lk(res_mu);
        bool ok = res_cv.wait_for(
            lk,
            std::chrono::milliseconds(proto::PROBE_TIMEOUT_MS),
            [&]() { return has_res || !alive; }
        );
        if (!ok || !has_res) return false;
        reply = last_res;
        return true;
        };

    // Автоматичний HELLO
    std::string reply;
    if (!send_and_wait("HELLO", reply)) {
        std::cerr << "HELLO failed or timed out.\n";
        alive = false;
        shutdown(sock, SD_BOTH);
        closesocket(sock);
        if (reader.joinable()) reader.join();
        return 1;
    }
    std::cout << "[Server] " << reply << "\n";
    if (reply.find(";ERR;") != std::string::npos) {
        alive = false;
        shutdown(sock, SD_BOTH);
        closesocket(sock);
        if (reader.joinable()) reader.join();
        return 1;
    }

    std::cout << "Commands:\n"
        << "  PROBE <token>\n"
        << "  OBS <id> <M1|M2> <ms> <tokens> <OK|ERR>\n"
        << "  STATS <M1|M2>\n"
        << "  SUB_ALERT <M1|M2|ALL>\n"
        << "  QUIT\n";

    std::string input;
    while (alive) {
        std::cout << "> " << std::flush;
        if (!std::getline(std::cin, input)) break;
        if (input.empty()) continue;

        // Перетворюємо пробіли в ';' для протоколу
        std::istringstream iss(input);
        std::vector<std::string> tokens;
        std::string tok;
        while (iss >> tok) tokens.push_back(tok);
        if (tokens.empty()) continue;

        std::string payload;
        for (size_t i = 0; i < tokens.size(); ++i) {
            if (i > 0) payload += ';';
            payload += tokens[i];
        }

        if (!send_and_wait(payload, reply)) {
            std::cout << "[Error] Timeout or server disconnected.\n";
            break;
        }
        std::cout << "[Server] " << reply << "\n";

        if (tokens[0] == "QUIT") break;
    }

    alive = false;
    shutdown(sock, SD_BOTH);
    closesocket(sock);
    if (reader.joinable()) reader.join();
    return 0;
}

// ---------- Тестовий режим T7 (--bench --port 50707 --clients N --probes 50) ----------
bool fetch_sys_metrics(SOCKET s, const std::string& cid, int& req_id, std::string& carry,
    double& cpu_ms, size_t& ram_kb) {
    std::string msg = "REQ;" + std::to_string(req_id++) + ";" + cid + ";SYS_METRICS\n";
    if (!send_all(s, msg.data(), static_cast<int>(msg.size()))) return false;
    std::string line;
    if (!recv_line(s, carry, line)) return false;
    auto p = proto::split(line, ';');
    if (p.size() == 5 && p[2] == "OK") {
        cpu_ms = std::stod(p[3]);
        ram_kb = static_cast<size_t>(std::stoull(p[4]));
        return true;
    }
    return false;
}

int run_benchmark(int port, int num_clients, int probes_per_client) {
    struct Conn {
        SOCKET sock = INVALID_SOCKET;
        std::string id;
        std::string carry;
        int req_id = 1;
    };

    std::vector<Conn> conns(num_clients);
    for (int i = 0; i < num_clients; ++i) {
        conns[i].id = "L" + std::to_string(i + 1);
        conns[i].sock = connect_to_server(port);
        if (conns[i].sock == INVALID_SOCKET) {
            std::cerr << "Failed to connect " << conns[i].id << "\n";
            return 1;
        }
        DWORD timeout = proto::PROBE_TIMEOUT_MS;
        setsockopt(conns[i].sock, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout), sizeof(timeout));

        std::string hello = "REQ;" + std::to_string(conns[i].req_id++) + ";" + conns[i].id + ";HELLO\n";
        std::string rep;
        if (!send_all(conns[i].sock, hello.data(), static_cast<int>(hello.size())) ||
            !recv_line(conns[i].sock, conns[i].carry, rep) ||
            rep.find(";OK;") == std::string::npos) {
            std::cerr << "HELLO failed for " << conns[i].id << ": " << rep << "\n";
            return 1;
        }
    }

    double cpu_start = 0.0, cpu_end = 0.0;
    size_t ram_dummy = 0, ram_end_kb = 0;
    fetch_sys_metrics(conns[0].sock, conns[0].id, conns[0].req_id, conns[0].carry, cpu_start, ram_dummy);

    std::atomic<int> total_ok{ 0 };
    std::atomic<int> total_err{ 0 };
    std::mutex rtt_mu;
    double sum_rtt_ms = 0.0;

    auto t_start = std::chrono::steady_clock::now();

    std::vector<std::thread> threads;
    for (int i = 0; i < num_clients; ++i) {
        threads.emplace_back([&, i]() {
            auto& c = conns[i];
            int local_ok = 0, local_err = 0;
            double local_rtt = 0.0;

            for (int k = 1; k <= probes_per_client; ++k) {
                std::string tok = c.id + "_" + std::to_string(k);
                std::string req = "REQ;" + std::to_string(c.req_id++) + ";" + c.id + ";PROBE;" + tok + "\n";

                auto p0 = std::chrono::steady_clock::now();
                bool ok = send_all(c.sock, req.data(), static_cast<int>(req.size()));
                std::string rep;
                if (ok) ok = recv_line(c.sock, c.carry, rep);
                auto p1 = std::chrono::steady_clock::now();

                if (ok && rep.find(";OK;" + tok) != std::string::npos) {
                    local_ok++;
                    local_rtt += std::chrono::duration<double, std::milli>(p1 - p0).count();
                }
                else {
                    local_err++;
                }
            }

            total_ok += local_ok;
            total_err += local_err;
            std::lock_guard<std::mutex> lk(rtt_mu);
            sum_rtt_ms += local_rtt;
            });
    }

    for (auto& t : threads) t.join();
    auto t_end = std::chrono::steady_clock::now();

    // Заміряємо CPU і RAM сервера ДО відключення клієнтів
    fetch_sys_metrics(conns[0].sock, conns[0].id, conns[0].req_id, conns[0].carry, cpu_end, ram_end_kb);

    // Коректне відключення всіх клієнтів
    for (auto& c : conns) {
        std::string quit = "REQ;" + std::to_string(c.req_id++) + ";" + c.id + ";QUIT\n";
        send_all(c.sock, quit.data(), static_cast<int>(quit.size()));
        shutdown(c.sock, SD_BOTH);
        closesocket(c.sock);
    }

    double T_sec = std::chrono::duration<double>(t_end - t_start).count();
    int S = total_ok.load();
    int E = total_err.load();
    double avg_rtt = (S > 0) ? (sum_rtt_ms / S) : 0.0;
    double throughput = (T_sec > 0.0) ? (S / T_sec) : 0.0;
    double delta_cpu = cpu_end - cpu_start;
    double cpu_pct = (T_sec > 0.0) ? (100.0 * (delta_cpu / 1000.0) / T_sec) : 0.0;

    std::cout << "\n=== T7 Benchmark Results ===\n"
        << "N=" << num_clients
        << " | S/E=" << S << "/" << E
        << " | T=" << std::fixed << std::setprecision(4) << T_sec << " s"
        << " | RTT_avg=" << std::setprecision(3) << avg_rtt << " ms"
        << " | S/T=" << std::setprecision(1) << throughput << " req/s"
        << " | CPU=" << std::setprecision(2) << delta_cpu << " ms (" << cpu_pct << "%)"
        << " | RAM=" << ram_end_kb << " KB\n";
    return 0;
}

int main(int argc, char* argv[]) {
    int port = 50707;
    std::string client_id = "A";
    bool bench = false;
    int num_clients = 1;
    int probes = 50;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc) port = std::stoi(argv[++i]);
        else if (arg == "--id" && i + 1 < argc) client_id = argv[++i];
        else if (arg == "--bench") bench = true;
        else if (arg == "--clients" && i + 1 < argc) num_clients = std::stoi(argv[++i]);
        else if (arg == "--probes" && i + 1 < argc) probes = std::stoi(argv[++i]);
    }

    WSADATA wsa{};
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        std::cerr << "WSAStartup failed\n";
        return 1;
    }

    int rc = bench ? run_benchmark(port, num_clients, probes)
        : run_interactive(port, client_id);

    WSACleanup();
    return rc;
}