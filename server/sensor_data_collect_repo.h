#pragma once

#ifdef __cplusplus
extern "C" {
#endif

#include <stdint.h>

typedef enum {
    SDC_EVT_FETCH_DONE,
    SDC_EVT_MAX,
} sdc_events_e;

typedef void (*sdc_event_handler)(sdc_events_e);
typedef void (*sdc_data_handler)(uint8_t *buf, int32_t buf_size);

typedef struct {
    sdc_event_handler evt_handler;
    uint8_t *file_path;
    int32_t interval;  // ms
} sdc_repo_config_s;

int sdc_init_repo(sdc_repo_config_s *config);
int sdc_subscribe_data(sdc_data_handler cbk);
int sdc_fetch_next_data(uint8_t **buf, int32_t *buf_size);

#ifdef __cplusplus
}
#endif
