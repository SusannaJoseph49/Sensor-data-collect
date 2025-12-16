#pragma once
#ifdef __cplusplus
extern "C" {
#endif

#include <stdbool.h>
#include <stdint.h>

typedef struct {
    char *ssid;
    char *pwd;
    char *ip_addr;
    int dump;
    int softap;
} sdc_config_s;

typedef enum {
    SDC_BINARY,        // =0
    SDC_INFERENCE,     // =1
    SDC_INF_ACC,       // =2
    SDC_POSTPROCESSING,// =3
    SDC_KEY_MAX,       // =4
} sdc_key_types_e;

typedef struct {
    int proto; // 0 is udp, 1 is tcp
} sdc_init_config_s;

typedef void (*sdc_recv_listener_t)(const char *path,
                                    const uint8_t *data,
                                    uint32_t size,
                                    void *user_ctx);

int sdc_init(void);
int sdc_init_config(sdc_init_config_s *);
int sdc_set_dump(int enable);
int sdc_post_buf(sdc_key_types_e, uint8_t *buf, uint32_t buf_len,
                 bool send_now);
int sdc_recv_buf(void);
int sdc_register_recv_listener(sdc_recv_listener_t listener, void *user_ctx);
void sdc_unregister_recv_listener(void);
int sdc_deinit(void);

#ifdef __cplusplus
}
#endif
