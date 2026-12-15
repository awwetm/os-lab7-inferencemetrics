#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>

#include "common/protocol.hpp"

#include <fstream>
#include <iostream>
#include <map>
#include <string>
#include <unordered_set>
#include <vector>

struct ModelStats {
    int total = 0;
    int ok = 0;
    int err = 0;
    long long sum_ok_ms = 0;
    long long sum_ok_tokens = 0;
};

struct ObsRecord {
    std::string id;
    std::string model;
    int ms = 0;
    int tokens = 0;
    std::string status;
    bool slow = false;
};

void save_metrics_csv(const std::map<std::string, ModelStats>& stats,
    const std::vector<ObsRecord>& records) {
    std::ofstream out("inference_metrics.csv", std::ios::trunc);
    if (!out.is_open()) return;

    out << "SECTION,model,total,ok,err,mean_ms,tokens\n";
    for (const auto& kv : stats) {
        const std::string& model = kv.first;
        const ModelStats& st = kv.second;
        std::string mean_str = (st.ok == 0) ? "NA" : std::to_string(st.sum_ok_ms / st.ok);
        out << "SUMMARY," << model << ','
            << st.total << ',' << st.ok << ',' << st.err << ','
            << mean_str << ',' << st.sum_ok_tokens << '\n';
    }

    out << "\nSECTION,id,model,ms,tokens,status,alert\n";
    for (const auto& r : records) {
        out << "OBS," << r.id << ',' << r.model << ','
            << r.ms << ',' << r.tokens << ',' << r.status << ','
            << (r.slow ? "SLOW" : "NORMAL") << '\n';
    }
    out.flush();
}

int main() {
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);

    DWORD my_pid = GetCurrentProcessId();
    proto::JournalLogger logger("journal.csv", my_pid, "AGGREGATOR");
    logger.log("-", "-", "START", "OK");

    std::map<std::string, ModelStats> stats;
    stats["M1"] = ModelStats{};
    stats["M2"] = ModelStats{};

    std::unordered_set<std::string> seen_ids;
    std::vector<ObsRecord> records;

    std::string raw;
    while (std::getline(std::cin, raw)) {
        std::string line = proto::strip_cr(raw);
        if (line.empty()) continue;

        auto parts = proto::split(line, ';');
        const std::string& op = parts[0];

        if (op == "PROBE" && parts.size() == 2) {
            std::cout << "ACK;" << parts[1] << '\n' << std::flush;
            logger.log("-", "-", "PROBE", "ACK:" + parts[1]);
            continue;
        }

        if (op == "OBS" && parts.size() == 6) {
            const std::string& id = parts[1];
            const std::string& model = parts[2];
            int ms = 0, tokens = 0;
            const std::string& status = parts[5];

            if (id.empty() || !proto::is_valid_model(model) ||
                !proto::parse_int_range(parts[3], 1, 100000, ms) ||
                !proto::parse_int_range(parts[4], 0, 100000, tokens) ||
                !proto::is_valid_status(status)) {
                std::cout << "ERR;BAD_REQUEST\n" << std::flush;
                logger.log("-", id, "OBS", "ERR:BAD_REQUEST");
                continue;
            }

            if (seen_ids.count(id)) {
                std::cout << "ERR;DUPLICATE\n" << std::flush;
                logger.log("-", id, "OBS", "ERR:DUPLICATE");
                continue;
            }

            seen_ids.insert(id);
            ModelStats& st = stats[model];
            st.total++;
            if (status == "OK") {
                st.ok++;
                st.sum_ok_ms += ms;
                st.sum_ok_tokens += tokens;
            }
            else {
                st.err++;
            }

            bool is_slow = (status == "OK" && ms >= proto::SLOW_THRESHOLD_MS);
            records.push_back(ObsRecord{ id, model, ms, tokens, status, is_slow });
            save_metrics_csv(stats, records);

            std::cout << "OK;" << (is_slow ? "SLOW" : "NORMAL") << '\n' << std::flush;
            logger.log("-", id, "OBS", is_slow ? "OK:SLOW" : "OK:NORMAL");
            continue;
        }

        if (op == "STATS" && parts.size() == 2) {
            const std::string& model = parts[1];
            if (!proto::is_valid_model(model)) {
                std::cout << "ERR;BAD_REQUEST\n" << std::flush;
                continue;
            }
            const ModelStats& st = stats[model];
            std::string mean_str = (st.ok == 0) ? "NA" : std::to_string(st.sum_ok_ms / st.ok);
            std::cout << "OK;" << st.total << ';' << st.ok << ';' << st.err << ';'
                << mean_str << ';' << st.sum_ok_tokens << '\n' << std::flush;
            logger.log("-", model, "STATS", "OK");
            continue;
        }

        if (op == "END") {
            save_metrics_csv(stats, records);
            std::cout << "ACK;END\n" << std::flush;
            logger.log("-", "-", "END", "OK");
            break;
        }

        std::cout << "ERR;UNKNOWN_OP\n" << std::flush;
    }

    save_metrics_csv(stats, records);
    return 0;
}