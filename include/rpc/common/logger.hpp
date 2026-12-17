#pragma once

#include <cstdio>
#include <ctime>

namespace rpc
{
#define LDBG 0
#define LINF 1
#define LERR 2

#ifndef LDEFAULT
#define LDEFAULT LINF
#endif

#define LOG(level, format, ...)                                                                            \
    do                                                                                                     \
    {                                                                                                      \
        if ((level) >= LDEFAULT)                                                                           \
        {                                                                                                  \
            time_t t = time(nullptr);                                                                      \
            struct tm lt;                                                                                  \
            localtime_r(&t, &lt);                                                                          \
            char time_tmp[32] = {0};                                                                       \
            strftime(time_tmp, sizeof(time_tmp) - 1, "%m-%d %T", &lt);                                     \
            std::fprintf(stdout, "[%s][%s:%d] " format "\n", time_tmp, __FILE__, __LINE__, ##__VA_ARGS__); \
        }                                                                                                  \
    } while (0)

#define DLOG(format, ...) LOG(LDBG, format, ##__VA_ARGS__)
#define ILOG(format, ...) LOG(LINF, format, ##__VA_ARGS__)
#define ELOG(format, ...) LOG(LERR, format, ##__VA_ARGS__)
} // namespace rpc
