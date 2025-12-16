#include "sensor_data_collect_common.h"

#define SDC_BUF_INIT \
    { NULL, 0 }

static sdc_buf_s g_data_buf[SDC_KEY_MAX] = {
    SDC_BUF_INIT,
};
static sdc_buf_s g_pkt_buf = { NULL, 0 };
static sdc_post_data_s g_sdc_post_data = { 0, NULL, 0, false };

static sem_t g_data_post_sem;
static sem_t g_data_sent_sem;

static pthread_t g_sdc_send_thread;
static volatile bool g_sdc_send_thread_run = false;

static void _reset_data_buffers(void);
static void _free_data_buffers(void);
static void _get_pkt_buf(void);
static int _send_dump(void);
static void *_sdc_send_task_thread(void *arg);

int sdc_send_module_init(void) {
    _reset_data_buffers();
    g_pkt_buf.buf = NULL;
    g_pkt_buf.buf_size = 0;

    g_sdc_post_data.key = 0;
    g_sdc_post_data.buf = NULL;
    g_sdc_post_data.buf_len = 0;
    g_sdc_post_data.send_now = false;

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

    g_sdc_send_thread_run = true;

    if (pthread_create(&g_sdc_send_thread, NULL,
                       _sdc_send_task_thread, NULL) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to create send task thread: %s\n",
                         strerror(errno));

        sem_destroy(&g_data_post_sem);
        sem_destroy(&g_data_sent_sem);
        g_sdc_send_thread_run = false;
        return -1;
    }

    pthread_setname_np(g_sdc_send_thread, "SDC_Dumpper");
    PD_LOG_INFO_MSG("[SDC] Send task thread created.\n");
    return 0;
}

void sdc_send_module_deinit(void) {
    if (g_sdc_send_thread_run) {
        g_sdc_send_thread_run = false;
        sem_post(&g_data_post_sem);

        if (pthread_join(g_sdc_send_thread, NULL) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to join send task thread: %s\n",
                             strerror(errno));
        } else {
            PD_LOG_INFO_MSG("[SDC] Send task thread joined successfully.\n");
        }
    }

    sem_destroy(&g_data_post_sem);
    sem_destroy(&g_data_sent_sem);

    _free_data_buffers();

    if (g_pkt_buf.buf) {
        free(g_pkt_buf.buf);
        g_pkt_buf.buf = NULL;
        g_pkt_buf.buf_size = 0;
    }
}

static void _reset_data_buffers(void) {
    for (int i = 0; i < SDC_KEY_MAX; i++) {
        g_data_buf[i].buf = NULL;
        g_data_buf[i].buf_size = 0;
    }
}

static void _free_data_buffers(void) {
    for (int i = 0; i < SDC_KEY_MAX; i++) {
        sdc_buf_s *tbuf = &g_data_buf[i];
        if (tbuf->buf) {
            free(tbuf->buf);
            tbuf->buf = NULL;
            tbuf->buf_size = 0;
        }
    }
}

static int _send_dump(void) {
    if (g_conn_handler.sock == -1) {
        PD_LOG_ERROR_MSG("[SDC] Socket not available for sending dump.\n");
        return -1;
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

    return res;
}

static void _get_pkt_buf(void) {
    uint32_t pkt_size = 8;
    int32_t num_items = 0;
    uint32_t offset = 0;

    for (int i = 0; i < SDC_KEY_MAX; i++) {
        sdc_buf_s *tbuf = &g_data_buf[i];
        if (tbuf->buf_size == 0 || tbuf->buf == NULL) continue;

        pkt_size += 8;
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
    if (!g_pkt_buf.buf) return;

    uint32_t t_magic_word = htonl(g_magic_word);
    memcpy(g_pkt_buf.buf, (uint8_t *)&t_magic_word, 4);
    offset += 4;

    uint32_t t_num_items = htonl(num_items);
    memcpy(g_pkt_buf.buf + offset, (uint8_t *)&t_num_items, 4);
    offset += 4;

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

static void *_sdc_send_task_thread(void *arg) {
    (void)arg;

    while (g_sdc_send_thread_run) {
        if (sem_wait(&g_data_post_sem) == -1) {
            if (errno == EINTR)
                continue;

            PD_LOG_ERROR_MSG(
                "[SDC] Send task: sem_wait on g_data_post_sem failed: %s\n",
                strerror(errno)
            );
            break;
        }

        if (!g_sdc_send_thread_run)
            break;

        if (g_sdc_post_data.send_now) {
            _get_pkt_buf();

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

        sem_post(&g_data_sent_sem);
    }

    PD_LOG_INFO_MSG("[SDC] Send task thread exiting.\n");
    return NULL;
}

int sdc_post_buf(sdc_key_types_e key, uint8_t *buf, uint32_t buf_len, bool send_now)
{
    SDC_LOG_INFO("[SDC] post buffer key(%d) size(%d) send_now(%d)\n",
                 key, buf_len, send_now);

    if (!buf || buf_len == 0) {
        PD_LOG_ERROR_MSG("[SDC] Invalid buffer or length for sdc_post_buf (key=%d)\n", key);
        return -1;
    }

    if (!g_sdc_send_thread_run) {
        PD_LOG_ERROR_MSG("[SDC] SDC not initialized or send thread not running for key=%d\n", key);
        return -1;
    }

    if (sem_wait(&g_data_sent_sem) == -1) {
        PD_LOG_ERROR_MSG("[SDC] Send task: sem_wait on g_data_sent_sem failed: %s\n",
                         strerror(errno));
        return -1;
    }

    sdc_buf_s *pkt = &g_data_buf[key];

    if (pkt->buf_size < buf_len) {
        if (pkt->buf_size != 0) {
            free(pkt->buf);
            pkt->buf = NULL;
            pkt->buf_size = 0;
        }

        pkt->buf = (uint8_t *)malloc(buf_len);
        if (!pkt->buf) {
            PD_LOG_ERROR_MSG("[SDC] failed to allocate memory for g_data_buf[%d]\n", key);
            sem_post(&g_data_sent_sem);
            return -1;
        }
        pkt->buf_size = buf_len;
    }

    memcpy(pkt->buf, buf, buf_len);

    g_sdc_post_data.key     = key;
    g_sdc_post_data.buf_len = buf_len;
    g_sdc_post_data.send_now = send_now;

    if (sem_post(&g_data_post_sem) == -1) {
        PD_LOG_ERROR_MSG("[SDC] sdc_post_buf: sem_post on g_data_post_sem failed: %s\n",
                         strerror(errno));
        sem_post(&g_data_sent_sem);
        return -1;
    }

    return 0;
}
