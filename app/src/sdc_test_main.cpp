#include <pthread.h>
#include <unistd.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <signal.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <mutex>
#include <queue>
#include <random>
#include <string>

volatile bool g_running = true;

void signal_handler(int sig)
{
    printf("\nAIFW Test: Received signal %d, shutting down...\n", sig);
    g_running = false;
}

extern "C" {
#include "sensor_data_collect/sensor_data_collect_public.h"
}

extern "C" {

static void sdc_app_recv_listener(const char *path,
                                  const uint8_t *data,
                                  uint32_t size,
                                  void *user_ctx)
{
    (void)user_ctx;
    const char *display_path = (path && path[0]) ? path : "<no path>";
    printf("AIFW Test: Listener received %u bytes for %s\n",
           size, display_path);
    if (data && size > 0) {
        printf("AIFW Test: First byte 0x%02X\n", data[0]);
    }
}

int sdc_test_main(int argc, char *argv[])
{
    sdc_init_config_s config;
    config.proto = 1;
    sdc_init_config(&config);

    if (sdc_register_recv_listener(sdc_app_recv_listener, NULL) != 0) {
        printf("AIFW Test: Failed to register receive listener\n");
    }

    printf("AIFW Test: SDC Initialized with TCP protocol\n");
    printf("AIFW Test: Continuous file server started\n");
    printf("AIFW Test: Waiting for files...\n");

    int file_count = 0;

    while (1) {
        printf("AIFW Test: Waiting for file #%d...\n", file_count + 1);

        int result = sdc_recv_buf();

        if (result == 0) {
            file_count++;
            printf("AIFW Test: File #%d received successfully\n", file_count);
            printf("AIFW Test: Total files received: %d\n", file_count);

            usleep(100000);
        } else {
            printf("AIFW Test: Failed to receive file #%d (error: %d)\n",
                   file_count + 1, result);
        }
    }

    sdc_unregister_recv_listener();
    sdc_deinit();
    return 0;
}

} // extern "C"
