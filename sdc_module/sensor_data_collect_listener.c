#include "sensor_data_collect_common.h"

static sdc_recv_listener_t g_recv_listener = NULL;
static void *g_recv_listener_ctx = NULL;

int sdc_register_recv_listener(sdc_recv_listener_t listener, void *user_ctx)
{
    if (!listener) {
        PD_LOG_ERROR_MSG("[SDC] register_recv_listener: listener is NULL\n");
        return -1;
    }

    g_recv_listener = listener;
    g_recv_listener_ctx = user_ctx;
    PD_LOG_INFO_MSG("[SDC] Receive listener registered.\n");
    return 0;
}

void sdc_unregister_recv_listener(void)
{
    g_recv_listener = NULL;
    g_recv_listener_ctx = NULL;
    PD_LOG_INFO_MSG("[SDC] Receive listener cleared.\n");
}

void sdc_notify_recv_listener(const char *path,
                              const uint8_t *data,
                              uint32_t size)
{
    if (!g_recv_listener)
        return;

    g_recv_listener(path ? path : "", data, size, g_recv_listener_ctx);
}
