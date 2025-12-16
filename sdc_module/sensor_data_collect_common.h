#pragma once

#include "sensor_data_collect_public.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include "pd_log.h"
#include "sensor_data_collect_connectivity_handler.h"
#include "sensor_data_collect_parser.h"

#define SERVER_PORT 8123

#define SDC_LOG_INFO(...)  printf(__VA_ARGS__)
#define SDC_LOG_ERROR(...) printf(__VA_ARGS__)

#define SDC_RECV_CHUNK_SIZE   1024
#define SDC_RECV_PATH_MAX     256
#define SDC_DEFAULT_RECV_PATH "/mnt/send_data/"
#define SDC_RECV_HEADER_LEN   (sizeof(uint16_t) + sizeof(uint32_t))
#define SDC_RECV_DEFAULT_FILE "incoming_file.bin"

typedef enum {
    SDC_UNINITIALIZED,
    SDC_DUMP_ON,
    SDC_DUMP_OFF,
} sdc_state_e;

typedef struct {
    uint8_t *buf;
    uint32_t buf_size;
} sdc_buf_s;

typedef struct {
    sdc_key_types_e key;
    uint8_t *buf;
    uint32_t buf_len;
    bool send_now;
} sdc_post_data_s;

typedef struct sdc_conn_handler_s sdc_conn_handler_s;
typedef int (*sdc_conn_create_sock)(sdc_conn_handler_s *);
typedef int (*sdc_conn_close_sock)(sdc_conn_handler_s *);
typedef int (*sdc_conn_send_sock)(sdc_conn_handler_s *, uint8_t *, int32_t);
typedef int (*sdc_conn_recv_sock)(sdc_conn_handler_s *, uint8_t *, int32_t);

struct sdc_conn_handler_s {
    sdc_conn_create_sock create;
    sdc_conn_close_sock  close;
    sdc_conn_send_sock   send;
    sdc_conn_recv_sock   recv;

    int sock;
    struct sockaddr_in serv_addr;
};

extern sdc_state_e g_sdc_state;
extern const uint32_t g_magic_word;
extern sdc_config_s g_sconfig;
extern char g_ip_addr[32];
extern int g_conn_proto;
extern sdc_conn_handler_s g_conn_handler;

/* Send / receive module hooks */
int sdc_send_module_init(void);
void sdc_send_module_deinit(void);

int sdc_recv_module_init(void);
void sdc_recv_module_deinit(void);

int sdc_prepare_tcp_server_socket(void);

void sdc_notify_recv_listener(const char *path,
                              const uint8_t *data,
                              uint32_t size);
