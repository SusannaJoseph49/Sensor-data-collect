#pragma once

#include <stdio.h>

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

// Log levels
typedef enum {
    PD_LOG_FATAL = 0,
    PD_LOG_ERROR,
    PD_LOG_WARNING,
    PD_LOG_INFO,
    PD_LOG_MONITOR,
    PD_LOG_DEBUG,
} pd_log_level_t;

// Global variable to store the current log level
extern pd_log_level_t g_log_level;

// Macros for easier logging
#define PD_LOG_MSG          printf
#define PD_LOG_DEBUG_MSG    printf
#define PD_LOG_MONITOR_MSG  printf
#define PD_LOG_INFO_MSG     printf
#define PD_LOG_WARNING_MSG  printf
#define PD_LOG_ERROR_MSG    printf
#define PD_LOG_FATAL_MSG    printf

#ifdef __cplusplus
}
#endif // __cplusplus
