// Interactive shell:  lsm_cli <dir>
//   put <key> <value> | get <key> | del <key> | scan <start> <end> | stats | quit
#include <iostream>
#include <sstream>
#include <string>

#include "lsm/db.hpp"

int main(int argc, char** argv) {
    if (argc < 2) { std::cerr << "usage: lsm_cli <dir>\n"; return 1; }
    auto db = lsm::DB::open(argv[1]);
    std::string line;
    while (std::cout << "> " << std::flush, std::getline(std::cin, line)) {
        std::istringstream in(line);
        std::string cmd, a, b;
        in >> cmd >> a;
        std::getline(in >> std::ws, b);
        if (cmd == "put") { db->put(a, b); std::cout << "OK\n"; }
        else if (cmd == "get") { auto v = db->get(a); std::cout << (v ? *v : "(not found)") << "\n"; }
        else if (cmd == "del") { db->del(a); std::cout << "OK\n"; }
        else if (cmd == "scan") {
            db->scan(a, b, [](const std::string& k, const std::string& v) { std::cout << k << " = " << v << "\n"; return true; });
        } else if (cmd == "stats") {
            db->wait_idle();
            auto s = db->stats();
            std::cout << "flushes " << s.flushes << ", compactions " << s.compactions << ", L0 " << s.l0_files
                      << ", L1 " << s.l1_files << "\n";
        } else if (cmd == "quit" || cmd == "exit") break;
        else if (!cmd.empty()) std::cout << "commands: put get del scan stats quit\n";
    }
}
