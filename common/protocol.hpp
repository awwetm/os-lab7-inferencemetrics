#pragma once

#include <chrono>
#include <cstdint>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

namespace proto {

    constexpr size_t MAX_REQ_BYTES = 512;
    constexpr size_t MAX_RES_BYTES = 4096;
    constexpr int SLOW_THRESHOLD_MS = 300;
    constexpr int PROBE_TIMEOUT_MS = 10000;

    inline std::string strip_cr(std::string s) {
        if (!s.empty() && s.back() == '\r') {
            s.pop_back();
        }
        return s;
    }

    inline std::vector<std::string> split(const std::string& line, char delim = ';') {
        std::vector<std::string> parts;
        std::string item;
        std::stringstream ss(line);
        while (std::getline(ss, item, delim)) {
            parts.push_back(item);
        }
        if (!line.empty() && line.back() == delim) {
            parts.push_back("");
        }
        return parts;
    }

    inline bool has_forbidden_chars(const std::string& s) {
        for (char c : s) {
            if (c == ';' || c == '\r' || c == '\n') return true;
        }
        return false;
    }

    inline bool parse_positive_int(const std::string& s, int& out) {
        if (s.empty()) return false;
        try {
            size_t idx = 0;
            long long val = std::stoll(s, &idx);
            if (idx != s.size() || val <= 0 || val > 2147483647LL) return false;
            out = static_cast<int>(val);
            return true;
        }
        catch (...) {
            return false;
        }
    }

    inline bool parse_int_range(const std::string& s, int min_v, int max_v, int& out) {
        if (s.empty()) return false;
        try {
            size_t idx = 0;
            long long val = std::stoll(s, &idx);
            if (idx != s.size() || val < min_v || val > max_v) return false;
            out = static_cast<int>(val);
            return true;
        }
        catch (...) {
            return false;
        }
    }

    inline bool is_valid_model(const std::string& m) {
        return m == "M1" || m == "M2";
    }

    inline bool is_valid_status(const std::string& st) {
        return st == "OK" || st == "ERR";
    }

    inline std::string now_iso_ms() {
        using namespace std::chrono;
        auto now = system_clock::now();
        auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
        std::time_t tt = system_clock::to_time_t(now);
        std::tm tm_buf{};
#ifdef _WIN32
        localtime_s(&tm_buf, &tt);
#else
        localtime_r(&tt, &tm_buf);
#endif
        std::ostringstream oss;
        oss << std::put_time(&tm_buf, "%Y-%m-%d %H:%M:%S")
            << '.' << std::setw(3) << std::setfill('0') << ms.count();
        return oss.str();
    }

    // Спільний потокобезпечний логер у journal.csv
    class JournalLogger {
    public:
        JournalLogger(const std::string& path, unsigned long pid, const std::string& role)
            : path_(path), pid_(pid), role_(role) {
            std::ifstream check(path_);
            bool empty = !check.good() || check.peek() == std::ifstream::traits_type::eof();
            check.close();
            if (empty) {
                std::ofstream out(path_, std::ios::app);
                if (out.is_open()) {
                    out << "timestamp,pid,role,client_id,req_or_evt,operation,result\n";
                }
            }
        }

        void log(const std::string& client_id,
            const std::string& req_or_evt,
            const std::string& op,
            const std::string& result) {
            std::lock_guard<std::mutex> lk(mu_);
            std::ofstream out(path_, std::ios::app);
            if (!out.is_open()) return;
            out << now_iso_ms() << ','
                << pid_ << ','
                << role_ << ','
                << client_id << ','
                << req_or_evt << ','
                << op << ','
                << result << '\n';
        }

    private:
        std::string path_;
        unsigned long pid_;
        std::string role_;
        std::mutex mu_;
    };

} // namespace proto