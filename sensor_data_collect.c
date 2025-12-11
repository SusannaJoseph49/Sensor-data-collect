#include "sensor_data_collect.h"

#include <arpa/inet.h>
#include <errno.h>
#include <mqueue.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <semaphore.h>   // Added for semaphores
#include <stdbool.h>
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
#define SDC_RECV_TIMEOUT_SEC  5
#define SDC_RECV_PATH_MAX     256
#define SDC_DEFAULT_RECV_PATH "/mnt/sdc_recv.bin"
#define SDC_RECV_HEADER_LEN   (sizeof(uint16_t) + sizeof(uint32_t))

/* ---------------------------------------------------------------------- */
/* Buffers and state tracking                                              */
/* ---------------------------------------------------------------------- */

typedef struct {
    uint8_t *buf;
    uint32_t buf_size;
} sdc_buf_s;

typedef enum {
    SDC_UNINITIALIZED,
    SDC_DUMP_ON,
    SDC_DUMP_OFF,
} sdc_state_e;

#define SDC_BUF_INIT \
 { NULL, 0 }

/* Per-key data buffer */
static sdc_buf_s g_data_buf[SDC_KEY_MAX] = {
    SDC_BUF_INIT,
};
static sdc_buf_s g_pkt_buf = { NULL, 0 };

static sdc_state_e g_sdc_state = SDC_UNINITIALIZED;
const uint32_t g_magic_word = 0x70736667;
static sdc_config_s g_sconfig;
static char g_ip_addr[32] = {0};
static int g_conn_proto = 0;

/* ---------------------------------------------------------------------- */
/* GLOBAL: structure for send thread                                      */
/* ---------------------------------------------------------------------- */

typedef struct {
    sdc_key_types_e key;
    uint8_t *buf;       // owned by sdc_post_buf until sent
    uint32_t buf_len;
    bool send_now;
} sdc_post_data_s;

static sdc_post_data_s g_sdc_post_data = { 0, NULL, 0, false };

/* Semaphores for synchronization */
static sem_t g_data_post_sem;   // waited by send thread
static sem_t g_data_sent_sem;   // posted by send thread

/* Thread info */
static pthread_t g_sdc_send_thread;
static volatile bool g_sdc_send_thread_run = false;

/* ---------------------------------------------------------------------- */
/* Socket interface abstraction                                           */
/* ---------------------------------------------------------------------- */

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

static sdc_conn_handler_s g_conn_handler = {
    NULL,
    NULL,
    NULL,
    NULL,
    -1,
    { 0 },
};

/* ---------------------------------------------------------------------- */
/* TCP Implementation                                                      */
/* ---------------------------------------------------------------------- */

static int _create_tcp_sock(sdc_conn_handler_s *hnd) {
    hnd->sock = socket(AF_INET, SOCK_STREAM, 0);
    if (hnd->sock < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: failed to fetch a socket fd: %s\n",
                         strerror(errno));
        return -1;
    }

    memset(&hnd->serv_addr, 0, sizeof(hnd->serv_addr));
    hnd->serv_addr.sin_family = AF_INET;
    hnd->serv_addr.sin_addr.s_addr = inet_addr(g_ip_addr);

    if (hnd->serv_addr.sin_addr.s_addr == INADDR_NONE) {
        PD_LOG_ERROR_MSG("[SDC] TCP: Invalid IP address: %s\n", g_ip_addr);
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    hnd->serv_addr.sin_port = htons(SERVER_PORT);

    if (connect(hnd->sock,
                (struct sockaddr *)&hnd->serv_addr,
                sizeof(hnd->serv_addr)) < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: failed to connect to %s:%d: %s\n",
                         g_ip_addr, SERVER_PORT, strerror(errno));
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    PD_LOG_INFO_MSG("[SDC] TCP: Connected to %s:%d\n", g_ip_addr, SERVER_PORT);
    return 0;
}

static int _send_data_tcp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len) {
    if (hnd->sock == -1) {
        PD_LOG_ERROR_MSG("[SDC] TCP: Socket not initialized for sending.\n");
        return -1;
    }

    fd_set wfds;
    struct timeval timeout;
    FD_ZERO(&wfds);
    FD_SET(hnd->sock, &wfds);

    timeout.tv_sec = 5;
    timeout.tv_usec = 0;

    int ret = select(hnd->sock + 1, NULL, &wfds, NULL, &timeout);
    if (ret < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: select error: %s\n", strerror(errno));
        return -1;
    } else if (ret == 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: select timeout\n");
        return -1;
    }

    if (FD_ISSET(hnd->sock, &wfds)) {
        int bytes_sent = send(hnd->sock, buf, len, 0);

        if (bytes_sent < 0) {
            PD_LOG_ERROR_MSG("[SDC] TCP: send data failed: %s\n", strerror(errno));
            return -1;
        } else if (bytes_sent == 0) {
            PD_LOG_DEBUG_MSG("[SDC] TCP: server disconnected\n");
            return -1;
        }

        SDC_LOG_INFO("[SDC] TCP sent %d bytes\n", bytes_sent);
    }

    return 0;
}

static int _recv_data_tcp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len) {
    if (!hnd || hnd->sock == -1 || !buf || len <= 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: invalid arguments to recv.\n");
        return -1;
    }

    int bytes = recv(hnd->sock, buf, len, 0);
    if (bytes < 0) {
        PD_LOG_ERROR_MSG("[SDC] TCP: recv failed: %s\n", strerror(errno));
    }

    return bytes;
}

/* ---------------------------------------------------------------------- */
/* UDP Implementation                                                     */
/* ---------------------------------------------------------------------- */

static int _create_udp_sock(sdc_conn_handler_s *hnd) {
    /* Creating socket file descriptor */
    if ((hnd->sock = socket(AF_INET, SOCK_DGRAM, 0)) < 0) {
        PD_LOG_ERROR_MSG("[SDC] UDP: failed to fetch a socket fd: %s\n",
                         strerror(errno));
        return -1;
    }

    memset(&hnd->serv_addr, 0, sizeof(hnd->serv_addr));
    hnd->serv_addr.sin_family = AF_INET;
    hnd->serv_addr.sin_addr.s_addr = inet_addr(g_ip_addr);

    if (hnd->serv_addr.sin_addr.s_addr == INADDR_NONE) {
        PD_LOG_ERROR_MSG("[SDC] UDP: Invalid IP address: %s\n", g_ip_addr);
        close(hnd->sock);
        hnd->sock = -1;
        return -1;
    }

    hnd->serv_addr.sin_port = htons(SERVER_PORT);

    PD_LOG_INFO_MSG("[SDC] UDP: Socket created for %s:%d\n",
                    g_ip_addr, SERVER_PORT);

    return 0;
}

static int _close_sock(sdc_conn_handler_s *hnd) {
    if (hnd->sock != -1) {
        if (close(hnd->sock) < 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to close socket fd %d: %s\n",
                             hnd->sock, strerror(errno));
        } else {
            PD_LOG_INFO_MSG("[SDC] Socket fd %d closed.\n", hnd->sock);
        }
        hnd->sock = -1;
    }
    return 0;
}

static int _send_data_udp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t size) {
    if (hnd->sock == -1) {
        PD_LOG_ERROR_MSG("[SDC] UDP: Socket not initialized for sending.\n");
        return -1;
    }

    ssize_t sent_bytes =
        sendto(hnd->sock, (uint8_t *)(buf), size, 0,
               (struct sockaddr *)&hnd->serv_addr, sizeof(hnd->serv_addr));

    if (sent_bytes != size) {
        PD_LOG_ERROR_MSG(
            "[SDC] UDP: sendto failed or partial send. Expected %ld, sent %ld: %s\n",
            (long)size, sent_bytes, strerror(errno));
        return -1;
    }

    SDC_LOG_INFO("[SDC] UDP sent %ld bytes\n", sent_bytes);
    return 0;
}

static int _recv_data_udp(sdc_conn_handler_s *hnd, uint8_t *buf, int32_t len) {
    if (!hnd || hnd->sock == -1 || !buf || len <= 0) {
        PD_LOG_ERROR_MSG("[SDC] UDP: invalid arguments to recv.\n");
        return -1;
    }

    struct sockaddr_in peer_addr;
    socklen_t addr_len = sizeof(peer_addr);
    int bytes =
        recvfrom(hnd->sock, buf, len, 0,
                 (struct sockaddr *)&peer_addr, &addr_len);
    if (bytes < 0) {
        PD_LOG_ERROR_MSG("[SDC] UDP: recvfrom failed: %s\n", strerror(errno));
    }

    return bytes;
}

static int _set_conn_handler(sdc_init_config_s *config) {
    if (!config) {
        PD_LOG_ERROR_MSG("[SDC] Invalid config for connection handler.\n");
        return -1;
    }

    memset(&g_conn_handler.serv_addr, 0, sizeof(g_conn_handler.serv_addr));
    g_conn_handler.sock = -1;
    g_conn_handler.close = _close_sock;
    g_conn_proto = config->proto;

    if (config->proto == 1) {
        g_conn_handler.create = _create_tcp_sock;
        g_conn_handler.send = _send_data_tcp;
        g_conn_handler.recv = _recv_data_tcp;
    } else {
        g_conn_handler.create = _create_udp_sock;
        g_conn_handler.send = _send_data_udp;
        g_conn_handler.recv = _recv_data_udp;
    }

    return 0;
}

/* ---------------------------------------------------------------------- */
/* Memory allocation for config                                           */
/* ---------------------------------------------------------------------- */

static int _alloc_config(sdc_config_s *config) {
    if (!config) return -1;

    config->ssid = (char *)malloc(64);
    if (config->ssid == NULL) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate memory for SSID\n");
        return -1;
    }

    config->pwd = (char *)malloc(64);
    if (config->pwd == NULL) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate memory for PWD\n");
        free(config->ssid);
        return -1;
    }

    config->ip_addr = (char *)malloc(32);
    if (config->ip_addr == NULL) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate memory for IP_ADDR\n");
        free(config->ssid);
        free(config->pwd);
        return -1;
    }

    memset(config->ssid, 0, 64);
    memset(config->pwd, 0, 64);
    memset(config->ip_addr, 0, 32);

    return 0;
}

static void _free_config(sdc_config_s *config) {
    if (!config) return;

    if (config->ssid) {
        free(config->ssid);
        config->ssid = NULL;
    }

    if (config->pwd) {
        free(config->pwd);
        config->pwd = NULL;
    }

    if (config->ip_addr) {
        free(config->ip_addr);
        config->ip_addr = NULL;
    }
}

/* ---------------------------------------------------------------------- */
/* Dump Sending Logic                                                     */
/* ---------------------------------------------------------------------- */

static int _send_dump(void) {
    if (g_conn_handler.sock == -1) {
        PD_LOG_ERROR_MSG("[SDC] Socket not available for sending dump.\n");
        return -1; // Indicate failure
    }

    if (!g_pkt_buf.buf || g_pkt_buf.buf_size == 0) {
        PD_LOG_ERROR_MSG("[SDC] Packet buffer is empty or not initialized for _send_dump.\n");
        return -1;
    }

    int res =
        g_conn_handler.send(&g_conn_handler, g_pkt_buf.buf, g_pkt_buf.buf_size);

    SDC_LOG_INFO("[SDC] send data buf size %d\n", g_pkt_buf.buf_size);

    if (res == -1) {
        PD_LOG_ERROR_MSG("[SDC] sending dump info fail %d\n", res);
    }

    return res; // Return 0 on success, -1 on failure
}

/* ---------------------------------------------------------------------- */
/* Packet Builder                                                         */
/* ---------------------------------------------------------------------- */

static void _get_pkt_buf(void) {
    // Assembles a network packet from all available sensor data buffers

    uint32_t pkt_size = 8;   // magic word(4) + number of items(4) Packet header
    int32_t num_items = 0;
    uint32_t offset = 0;

    for (int i = 0; i < SDC_KEY_MAX; i++) {
        sdc_buf_s *tbuf = &g_data_buf[i];
        if (tbuf->buf_size == 0 || tbuf->buf == NULL) continue;

        pkt_size += 8; // key(4), length(4)
        pkt_size += tbuf->buf_size;
        num_items++;
    }

    SDC_LOG_INFO("[SDC] required packet size %d number of items %d\n",
                 pkt_size, num_items);

    if (pkt_size != g_pkt_buf.buf_size) {
        if (g_pkt_buf.buf_size != 0) {
            free(g_pkt_buf.buf);
            g_pkt_buf.buf = NULL;
            g_pkt_buf.buf_size = 0;
        }
        if (pkt_size > 0) {
            g_pkt_buf.buf_size = pkt_size;
            g_pkt_buf.buf = (uint8_t *)malloc(pkt_size);
            if(!g_pkt_buf.buf) {
                PD_LOG_ERROR_MSG("[SDC] failed to allocate packet buffer of size %d\n", pkt_size);
                g_pkt_buf.buf_size = 0;
                return;
            }
        }
    }
    /* Cannot proceed without buffer */
    if (!g_pkt_buf.buf) return;

    /* ------------------------------------------------------------------ */
    /* Write packet header: magic_word, num_items                         */
    /* ------------------------------------------------------------------ */
    uint32_t t_magic_word = htonl(g_magic_word);
    memcpy(g_pkt_buf.buf, (uint8_t *)&t_magic_word, 4);
    offset += 4;

    uint32_t t_num_items = htonl(num_items);
    memcpy(g_pkt_buf.buf + offset, (uint8_t *)&t_num_items, 4);
    offset += 4;

    /* ------------------------------------------------------------------ */
    /* Serialize each buffer: key | length | data                         */
    /* ------------------------------------------------------------------ */
    for (int i = 0; i < SDC_KEY_MAX; i++) {
        sdc_buf_s *tbuf = &g_data_buf[i];
        if (tbuf->buf_size == 0 || tbuf->buf == NULL) continue;

        int key = htonl(i);
        int key_len = htonl(tbuf->buf_size);

        memcpy(g_pkt_buf.buf + offset, (uint8_t *)&key, 4);
        offset += 4;

        memcpy(g_pkt_buf.buf + offset, (uint8_t *)&key_len, 4);
        offset += 4;

        memcpy(g_pkt_buf.buf + offset, tbuf->buf, tbuf->buf_size);
        offset += tbuf->buf_size;
    }
}

static int _sdc_set_ip(char *ipaddr) {
    if (!ipaddr) {
        PD_LOG_ERROR_MSG("[SDC] IP address string is NULL\n");
        return -1;
    }

    memset(g_ip_addr, 0, 32);
    strncpy(g_ip_addr, ipaddr, 31);
    g_ip_addr[31] = '\0';

    PD_LOG_DEBUG_MSG("[SDC] set debugging IP %s\n", g_ip_addr);
    return 0;
}

static int _set_dump(int enable) {
    if (enable) {
        if (g_conn_handler.sock == -1) {

            // Create socket for dump ON
            if ( g_conn_handler.create(&g_conn_handler) != 0 ) {
                PD_LOG_ERROR_MSG("[SDC] Failed to create socket for dump ON\n");
                return -1;
            }
        }

        g_sdc_state = SDC_DUMP_ON;
        PD_LOG_INFO_MSG("[SDC] SDC Dump ON\n");

    } else {

        // Turn dump OFF → close socket
        g_conn_handler.close(&g_conn_handler);
        g_sdc_state = SDC_DUMP_OFF;
        PD_LOG_INFO_MSG("[SDC] SDC Dump OFF\n");
    }

    return 0;
}

static int _handle_softap_command(void) {
    SDC_LOG_INFO("[SDC] Fetched SoftAP info: SSID:%s PWD:%s \n",
                 g_sconfig.ssid,
                 g_sconfig.pwd);

    // Start the SoftAP with the configured SSID & Password
    sdc_start_softap(g_sconfig.ssid, g_sconfig.pwd);

    return 0;
}

static int _handle_sta_command(void) {
    SDC_LOG_INFO("[SDC] Fetched STA info: SSID:%s PWD:%s IP:%s dump:%d\n",
                 g_sconfig.ssid,
                 g_sconfig.pwd,
                 g_sconfig.ip_addr,
                 g_sconfig.dump);

    // Connect WiFi in STA mode
    sdc_connect_wifi(g_sconfig.ssid, g_sconfig.pwd);

    // Set IP address that connectivity handler will use for socket
    SDC_LOG_DEBUG_MSG("[SDC] Setting IP address %s\n", g_sconfig.ip_addr);

    if (_sdc_set_ip(g_sconfig.ip_addr) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to set IP from STA config\n");
        return -1;
    }

    // Enable or disable dump based on config
    if (g_sconfig.dump == 1) {
        if (_set_dump(1) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to enable dump in _handle_sta_command\n");
            return -1;
        }
    } else {
        if (_set_dump(0) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to disable dump in _handle_sta_command\n");
            return -1;
        }
    }

    return 0;
}

static void *_sdc_send_task_thread(void *arg) {
    (void)arg;

    while (g_sdc_send_thread_run) {

        // Wait for sdc_post_buf to post data
        if (sem_wait(&g_data_post_sem) == -1) {
            if (errno == EINTR) 
                continue;    // Interrupted by signal

            PD_LOG_ERROR_MSG(
                "[SDC] Send task: sem_wait on g_data_post_sem failed: %s\n",
                strerror(errno)
            );
            break;          // Exit thread on semaphore errors
        }

        // Check flag after sem_wait in case deinit occurred
        if (!g_sdc_send_thread_run)
            break;

        // -------------------------------------------------------
        // Data is posted, process it
        // g_sdc_post_data now contains:
        //      - key
        //      - send_now flag
        // The actual data is already in g_data_buf[g_sdc_post_data.key]
        // -------------------------------------------------------

        if (g_sdc_post_data.send_now) {
            _get_pkt_buf();       // Prepare packet from g_data_buf

            if (_send_dump() != 0) {
                PD_LOG_ERROR_MSG(
                    "[SDC] Send task failed to send data for key %d\n",
                    g_sdc_post_data.key
                );
            }
        } else {
            SDC_LOG_INFO(
                "[SDC] Send task: send_now is false for key %d, not sending.\n",
                g_sdc_post_data.key
            );
        }

        // Signal that data has been processed
        sem_post(&g_data_sent_sem);
    }

    PD_LOG_INFO_MSG("[SDC] Send task thread exiting.\n");
    return NULL;
}

static int _sdc_init(sdc_init_config_s *config) {
    if (g_sdc_state != SDC_UNINITIALIZED) {
        PD_LOG_ERROR_MSG("[SDC] SDC already started state(%d)\n", g_sdc_state);
        return -1;
    }

    if (!config) {
        PD_LOG_ERROR_MSG("[SDC] Init config is NULL\n");
        return -1;
    }

    /* ----------------------------------------------
     * 1. Initialize all global buffers
     * ---------------------------------------------- */
    for (int i = 0; i < SDC_KEY_MAX; i++) {
        sdc_buf_s *tbuf = &g_data_buf[i];
        tbuf->buf = NULL;
        tbuf->buf_size = 0;
    }

    g_pkt_buf.buf = NULL;
    g_pkt_buf.buf_size = 0;

    /* Data for posting */
    g_sdc_post_data.key = 0;
    g_sdc_post_data.buf = NULL;
    g_sdc_post_data.buf_len = 0;
    g_sdc_post_data.send_now = false;

    /* ----------------------------------------------
     * 2. Initialize semaphores
     * ---------------------------------------------- */
    if (sem_init(&g_data_post_sem, 0, 0) == -1) {
        PD_LOG_ERROR_MSG("[SDC] Failed to initialize g_data_post_sem: %s\n",
                         strerror(errno));
        return -1;
    }

    if (sem_init(&g_data_sent_sem, 0, 1) == -1) {
        PD_LOG_ERROR_MSG("[SDC] Failed to initialize g_data_sent_sem: %s\n",
                         strerror(errno));
        sem_destroy(&g_data_post_sem);
        return -1;
    }

    /* ----------------------------------------------
     * 3. Start send thread
     * ---------------------------------------------- */
    g_sdc_send_thread_run = true;

    if (pthread_create(&g_sdc_send_thread, NULL,
                       _sdc_send_task_thread, NULL) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to create send task thread: %s\n",
                         strerror(errno));

        /* Cleanup */
        sem_destroy(&g_data_post_sem);
        sem_destroy(&g_data_sent_sem);
        return -1;
    }

    pthread_setname_np(g_sdc_send_thread, "SDC_Dumpper");
    PD_LOG_INFO_MSG("[SDC] Send task thread created.\n");

    /* ----------------------------------------------
     * 4. Allocate config memory
     * ---------------------------------------------- */
    if (_alloc_config(&g_sconfig) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to allocate config memory.\n");
        goto init_fail_cleanup;
    }

    /* ----------------------------------------------
     * 5. Read config file (SoftAP / STA info)
     * ---------------------------------------------- */
    if (sdc_get_target_info(&g_sconfig) != 0) {
        PD_LOG_ERROR_MSG("[SDC] target info file not exist or sdc_get_target_info failed.\n");
        goto init_fail_cleanup;
    }

    /* ----------------------------------------------
     * 6. Choose mode
     * ---------------------------------------------- */
    if (g_sconfig.softap == 1) {
        if (_handle_softap_command() != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to handle SoftAP command.\n");
            goto init_fail_cleanup;
        }
    } else {
        if (_set_conn_handler(config) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Connection handler not set due to invalid config.\n");
            goto init_fail_cleanup;
        }

        if (_handle_sta_command() != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to handle STA command.\n");
            goto init_fail_cleanup;
        }
    }

    PD_LOG_INFO_MSG("[SDC] SDC Initialized successfully. State: DUMP_ON\n");
    return 0;

/* ------------------------------------------------------------
 * Failure cleanup
 * ------------------------------------------------------------ */
init_fail_cleanup:
    g_sdc_send_thread_run = false;
    sem_post(&g_data_post_sem);      // Wake thread so it can exit
    pthread_join(g_sdc_send_thread, NULL);

    _free_config(&g_sconfig);

    sem_destroy(&g_data_post_sem);
    sem_destroy(&g_data_sent_sem);

    return -1;
}

int sdc_post_buf(sdc_key_types_e key, uint8_t *buf, uint32_t buf_len, bool send_now)
{
    SDC_LOG_INFO("[SDC] post buffer key(%d) size(%d) send_now(%d)\n",
                 key, buf_len, send_now);

    // Validate input
    if (!buf || buf_len == 0) {
        PD_LOG_ERROR_MSG("[SDC] Invalid buffer or length for sdc_post_buf (key=%d)\n", key);
        return -1;
    }

    // Check if send thread is running
    if (!g_sdc_send_thread_run) {
        PD_LOG_ERROR_MSG("[SDC] SDC not initialized or send thread not running for key=%d\n", key);
        return -1;
    }

    // Wait for previous send to complete
    if (sem_wait(&g_data_sent_sem) == -1) {
        PD_LOG_ERROR_MSG("[SDC] Send task: sem_wait on g_data_sent_sem failed: %s\n",
                         strerror(errno));
        return -1;
    }

    // Copy data into g_data_buf[key]
    sdc_buf_s *pkt = &g_data_buf[key];

    // Reallocate packet buffer if needed
    if (pkt->buf_size < buf_len) {
        if (pkt->buf_size != 0) {
            free(pkt->buf);
            pkt->buf = NULL;
            pkt->buf_size = 0;
        }

        pkt->buf = (uint8_t *)malloc(buf_len);
        if (!pkt->buf) {
            PD_LOG_ERROR_MSG("[SDC] failed to allocate memory for g_data_buf[%d]\n", key);
            return -1;
        }
        pkt->buf_size = buf_len;
    }

    memcpy(pkt->buf, buf, buf_len);

    // Populate global send info
    g_sdc_post_data.key     = key;
    g_sdc_post_data.buf_len = buf_len;
    g_sdc_post_data.send_now = send_now;

    // Signal send thread that data is ready
    if (sem_post(&g_data_post_sem) == -1) {
        PD_LOG_ERROR_MSG("[SDC] sdc_post_buf: sem_post on g_data_post_sem failed: %s\n",
                         strerror(errno));
        return -1;
    }

    // Return immediately; actual send happens asynchronously
    return 0;
}

static int _resolve_mnt_path(const char *file_name, char *resolved_path,
                             size_t path_len)
{
    if (!resolved_path || path_len == 0) {
        return -1;
    }

    if (!file_name || file_name[0] == '\0') {
        strncpy(resolved_path, SDC_DEFAULT_RECV_PATH, path_len - 1);
        resolved_path[path_len - 1] = '\0';
    } else if (file_name[0] == '/') {
        strncpy(resolved_path, file_name, path_len - 1);
        resolved_path[path_len - 1] = '\0';
    } else {
        snprintf(resolved_path, path_len, "/mnt/%s", file_name);
    }

    if (strncmp(resolved_path, "/mnt/", 5) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Destination path %s is outside /mnt.\n",
                         resolved_path);
        return -1;
    }

    return 0;
}

static int _ensure_parent_dirs(const char *absolute_path)
{
    if (!absolute_path) return -1;

    char path_buf[SDC_RECV_PATH_MAX];
    strncpy(path_buf, absolute_path, sizeof(path_buf) - 1);
    path_buf[sizeof(path_buf) - 1] = '\0';

    size_t len = strlen(path_buf);
    if (len == 0) return -1;

    for (size_t i = 1; i < len; ++i) {
        if (path_buf[i] != '/') continue;

        char saved = path_buf[i];
        path_buf[i] = '\0';

        if (access(path_buf, F_OK) != 0) {
            if (mkdir(path_buf, 0755) != 0 && errno != EEXIST) {
                PD_LOG_ERROR_MSG("[SDC] Failed to create directory %s: %s\n",
                                 path_buf, strerror(errno));
                return -1;
            }
        }

        path_buf[i] = saved;
    }

    return 0;
}

static int _wait_for_socket_readable(int sock)
{
    fd_set rfds;
    FD_ZERO(&rfds);
    FD_SET(sock, &rfds);

    struct timeval timeout;
    timeout.tv_sec = SDC_RECV_TIMEOUT_SEC;
    timeout.tv_usec = 0;

    int ready = select(sock + 1, &rfds, NULL, NULL, &timeout);
    if (ready < 0) {
        PD_LOG_ERROR_MSG("[SDC] select failed while waiting for data: %s\n",
                         strerror(errno));
        return -1;
    }

    if (ready == 0 || !FD_ISSET(sock, &rfds)) {
        PD_LOG_ERROR_MSG("[SDC] Timeout waiting for incoming data.\n");
        return 0;
    }

    return 1;
}

static int _recv_exact(sdc_conn_handler_s *hnd, uint8_t *buf, size_t len)
{
    size_t total = 0;

    while (total < len) {
        int wait_res = _wait_for_socket_readable(hnd->sock);
        if (wait_res <= 0) {
            return -1;
        }

        int bytes = hnd->recv(hnd, buf + total, (int32_t)(len - total));
        if (bytes <= 0) {
            PD_LOG_ERROR_MSG("[SDC] recv returned %d while expecting %zu bytes\n",
                             bytes, len - total);
            return -1;
        }

        total += (size_t)bytes;
    }

    return 0;
}

int sdc_recv_buf(const char *file_name)
{
    if (g_sdc_state == SDC_UNINITIALIZED) {
        PD_LOG_ERROR_MSG("[SDC] SDC not initialized. Cannot receive data.\n");
        return -1;
    }

    if (!g_conn_handler.recv || g_conn_handler.sock == -1) {
        PD_LOG_ERROR_MSG("[SDC] Connection handler not ready for receive.\n");
        return -1;
    }

    if (g_conn_proto != 1) {
        PD_LOG_ERROR_MSG("[SDC] sdc_recv_buf requires TCP (set proto=1).\n");
        return -1;
    }

    uint8_t header[SDC_RECV_HEADER_LEN];
    if (_recv_exact(&g_conn_handler, header, sizeof(header)) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to read receive header.\n");
        return -1;
    }

    uint16_t net_path_len;
    uint32_t net_file_size;
    memcpy(&net_path_len, header, sizeof(uint16_t));
    memcpy(&net_file_size, header + sizeof(uint16_t), sizeof(uint32_t));

    uint16_t path_len = ntohs(net_path_len);
    uint32_t file_size = ntohl(net_file_size);

    if (path_len == 0 || path_len >= SDC_RECV_PATH_MAX) {
        PD_LOG_ERROR_MSG("[SDC] Invalid path length %u in receive header.\n",
                         path_len);
        return -1;
    }

    char remote_path[SDC_RECV_PATH_MAX];
    if (_recv_exact(&g_conn_handler, (uint8_t *)remote_path, path_len) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to read remote path from stream.\n");
        return -1;
    }
    remote_path[path_len] = '\0';

    const char *path_hint = (file_name && file_name[0]) ? file_name : remote_path;

    char resolved_path[SDC_RECV_PATH_MAX] = {0};
    if (_resolve_mnt_path(path_hint, resolved_path, sizeof(resolved_path)) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to resolve receive path.\n");
        return -1;
    }

    if (_ensure_parent_dirs(resolved_path) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to create parent directories for %s\n",
                         resolved_path);
        return -1;
    }

    FILE *fp = fopen(resolved_path, "wb");
    if (!fp) {
        PD_LOG_ERROR_MSG("[SDC] Failed to open %s for writing: %s\n",
                         resolved_path, strerror(errno));
        return -1;
    }

    uint8_t recv_buf[SDC_RECV_CHUNK_SIZE];
    uint32_t total_written = 0;
    uint32_t remaining = file_size;

    while (remaining > 0) {
        size_t chunk =
            (remaining > SDC_RECV_CHUNK_SIZE) ? SDC_RECV_CHUNK_SIZE : remaining;

        if (_recv_exact(&g_conn_handler, recv_buf, chunk) != 0) {
            fclose(fp);
            remove(resolved_path);
            PD_LOG_ERROR_MSG("[SDC] Failed while receiving file payload.\n");
            return -1;
        }

        size_t written = fwrite(recv_buf, 1, chunk, fp);
        if (written != chunk) {
            PD_LOG_ERROR_MSG("[SDC] Failed to write %zu bytes to %s\n",
                             chunk, resolved_path);
            fclose(fp);
            remove(resolved_path);
            return -1;
        }

        total_written += (uint32_t)chunk;
        remaining -= (uint32_t)chunk;
    }

    fclose(fp);

    if (total_written != file_size) {
        PD_LOG_ERROR_MSG("[SDC] Received %u bytes but expected %u\n",
                         total_written, file_size);
        remove(resolved_path);
        return -1;
    }

    PD_LOG_INFO_MSG("[SDC] Received %u bytes saved to %s\n",
                    total_written, resolved_path);

    return 0;
}

int sdc_set_dump(int enable) {
    if(g_sdc_state == SDC_UNINITIALIZED) {
        PD_LOG_ERROR_MSG("[SDC] SDC not initialized. Cannot set dump.\n");
        return -1;
    }
    return _set_dump(enable);
}

int sdc_init(void){
    sdc_init_config_s config;
    config.proto = 0; // default to udp
    return _sdc_init(&config);
}

static int _sdc_init_config(sdc_init_config_s *config) {
    if (!config) {
        PD_LOG_ERROR_MSG("[SDC] _sdc_init_config: config is NULL\n");
        return -1;
    }
    return _sdc_init(config);
}

int sdc_deinit(void) {
    // Already deinitialized or never initialized
    if (g_sdc_state == SDC_UNINITIALIZED) {
        PD_LOG_INFO_MSG("[SDC] SDC already deinitialized or not initialized.\n");
        return 0;
    }

    PD_LOG_INFO_MSG("[SDC] Deinitializing SDC...\n");

    // Stop send thread
    g_sdc_send_thread_run = false;

    // Wake the thread in case it is stuck in sem_wait()
    sem_post(&g_data_post_sem);

    // Join send thread
    if (pthread_join(g_sdc_send_thread, NULL) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to join send task thread: %s\n",
                         strerror(errno));
    } else {
        PD_LOG_INFO_MSG("[SDC] Send task thread joined successfully.\n");
    }

    g_sdc_state = SDC_UNINITIALIZED;

    // Free config strings
    _free_config(&g_sconfig);

    // Free sensor data buffers
    for (int i = 0; i < SDC_KEY_MAX; i++) {
        sdc_buf_s *tbuf = &g_data_buf[i];
        SDC_LOG_INFO("[SDC] deinit key %d buf %p len %d \n",
                     i, tbuf->buf, tbuf->buf_size);

        if (tbuf->buf) {
            free((void *)tbuf->buf);
            tbuf->buf = NULL;
            tbuf->buf_size = 0;
        }
    }

    // Free packet buffer
    if (g_pkt_buf.buf) {
        free((void *)g_pkt_buf.buf);
        SDC_LOG_INFO("[SDC] deinit g_pkt buf %p len %d\n",
                     g_pkt_buf.buf, g_pkt_buf.buf_size);

        g_pkt_buf.buf = NULL;
        g_pkt_buf.buf_size = 0;
    }

    // Destroy semaphores
    sem_destroy(&g_data_post_sem);
    sem_destroy(&g_data_sent_sem);

    // Close socket (TCP/UDP)
    g_conn_handler.close(&g_conn_handler);

    PD_LOG_INFO_MSG("[SDC] SDC deinitialized successfully.\n");

    return 0;
}
