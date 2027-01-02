#include "orch/log_text.hpp"

#include <string>

#include <gtest/gtest.h>

TEST(LogText, KeepsOrdinaryNames) { EXPECT_EQ(orch::log_text("host-1 (gpu)"), "host-1 (gpu)"); }

TEST(LogText, IsAlwaysOneShortPrintableLine) {
    EXPECT_EQ(orch::log_text("a\nnode b connected\r\x1b[31m\x7f"), "a?node b connected??[31m?");
    EXPECT_EQ(orch::log_text(std::string("a\0b", 3)), "a?b");
    EXPECT_EQ(orch::log_text("caf\xc3\xa9"), "caf??");
    EXPECT_EQ(orch::log_text(std::string(100, 'x')), std::string(100, 'x'));
    EXPECT_EQ(orch::log_text(std::string(5000, 'x')), std::string(100, 'x') + "...");
}
