#pragma once

#include <string>
#include <string_view>

namespace orch {

// Text from a client, made safe for a log line: printable ASCII only, so it can't
// forge lines or control a terminal, and short, so it can't flood the log.
inline std::string log_text(std::string_view text, std::size_t max_length = 100) {
    std::string out(text.substr(0, max_length));
    for (char& c : out) {
        if (c < ' ' || c > '~') c = '?';
    }
    if (text.size() > max_length) out += "...";
    return out;
}

}  // namespace orch
