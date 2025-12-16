#include "sensor_data_collect_common.h"

static int _resolve_mnt_path(const char *remote_path,
                             char *resolved_path,
                             size_t path_len);
static int _ensure_parent_dirs(const char *absolute_path);
static int _recv_exact(sdc_conn_handler_s *hnd, uint8_t *buf, size_t len);
static int _sdc_recv_one_packet(void);

int sdc_recv_module_init(void) {
    return 0;
}

void sdc_recv_module_deinit(void) {
}

static int _sdc_recv_one_packet(void) {
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);

    int client_sock = accept(g_conn_handler.sock,
                             (struct sockaddr *)&client_addr,
                             &client_len);
    if (client_sock < 0) {
        PD_LOG_ERROR_MSG("[SDC] accept failed: %s\n", strerror(errno));
        return -1;
    }

    char client_ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &client_addr.sin_addr,
              client_ip, sizeof(client_ip));
    PD_LOG_INFO_MSG("[SDC] Accepted connection from %s:%d\n",
                    client_ip, ntohs(client_addr.sin_port));

    sdc_conn_handler_s client_handler = g_conn_handler;
    client_handler.sock = client_sock;

    uint8_t header[SDC_RECV_HEADER_LEN];
    if (_recv_exact(&client_handler, header, sizeof(header)) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to read receive header.\n");
        close(client_sock);
        return -1;
    }

    uint16_t path_len_net;
    uint32_t file_size_net;
    memcpy(&path_len_net, header, sizeof(uint16_t));
    memcpy(&file_size_net, header + sizeof(uint16_t), sizeof(uint32_t));

    uint16_t path_len = ntohs(path_len_net);
    uint32_t file_size = ntohl(file_size_net);

    if (path_len >= SDC_RECV_PATH_MAX) {
        PD_LOG_ERROR_MSG("[SDC] Incoming path too long (%u bytes)\n",
                         path_len);
        close(client_sock);
        return -1;
    }

    char remote_path[SDC_RECV_PATH_MAX] = {0};
    if (path_len > 0) {
        if (_recv_exact(&client_handler,
                        (uint8_t *)remote_path,
                        path_len) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Failed to read remote path.\n");
            close(client_sock);
            return -1;
        }
        remote_path[path_len] = '\0';
    }

    char resolved_path[SDC_RECV_PATH_MAX];
    if (_resolve_mnt_path(remote_path, resolved_path,
                          sizeof(resolved_path)) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to resolve destination path.\n");
        close(client_sock);
        return -1;
    }

    if (_ensure_parent_dirs(resolved_path) != 0) {
        PD_LOG_ERROR_MSG("[SDC] Failed to create parent directories for %s\n",
                         resolved_path);
        close(client_sock);
        return -1;
    }

    FILE *fp = fopen(resolved_path, "wb");
    if (!fp) {
        PD_LOG_ERROR_MSG("[SDC] fopen(%s) failed: %s\n",
                         resolved_path, strerror(errno));
        close(client_sock);
        return -1;
    }

    uint8_t recv_buf[SDC_RECV_CHUNK_SIZE];
    uint32_t remaining = file_size;
    uint8_t *listener_buf = NULL;
    uint32_t listener_copied = 0;

    if (file_size > 0) {
        listener_buf = (uint8_t *)malloc(file_size);
        if (!listener_buf) {
            PD_LOG_ERROR_MSG("[SDC] Failed to allocate %u bytes for listener buffer.\n",
                             file_size);
        }
    }

    while (remaining > 0) {
        size_t chunk = (remaining > sizeof(recv_buf))
                         ? sizeof(recv_buf)
                         : remaining;

        if (_recv_exact(&client_handler, recv_buf, chunk) != 0) {
            PD_LOG_ERROR_MSG("[SDC] Error receiving payload chunk.\n");
            fclose(fp);
            remove(resolved_path);
            close(client_sock);
            if (listener_buf) {
                free(listener_buf);
            }
            return -1;
        }

        size_t written = fwrite(recv_buf, 1, chunk, fp);
        if (written != chunk) {
            PD_LOG_ERROR_MSG("[SDC] fwrite failed for %s (%zu/%zu)\n",
                             resolved_path, written, chunk);
            fclose(fp);
            remove(resolved_path);
            close(client_sock);
            if (listener_buf) {
                free(listener_buf);
            }
            return -1;
        }

        remaining -= (uint32_t)chunk;

        if (listener_buf) {
            memcpy(listener_buf + listener_copied, recv_buf, chunk);
            listener_copied += (uint32_t)chunk;
        }
    }

    fclose(fp);
    close(client_sock);

    PD_LOG_INFO_MSG("[SDC] Received %u bytes saved to %s\n",
                    file_size, resolved_path);

    if (listener_buf) {
        sdc_notify_recv_listener(resolved_path, listener_buf, file_size);
        free(listener_buf);
    } else {
        sdc_notify_recv_listener(resolved_path, NULL, file_size);
    }

    return 0;
}

static int _resolve_mnt_path(const char *remote_path,
                             char *resolved_path,
                             size_t path_len)
{
    if (!resolved_path || path_len == 0) {
        return -1;
    }

    const char *clean = remote_path && remote_path[0]
                            ? remote_path
                            : SDC_RECV_DEFAULT_FILE;

    while (*clean == '/') {
        clean++;
    }

    int written = snprintf(resolved_path, path_len,
                           "%s%s", SDC_DEFAULT_RECV_PATH, clean);
    if (written < 0 || (size_t)written >= path_len) {
        PD_LOG_ERROR_MSG("[SDC] Destination path too long (%s%s)\n",
                         SDC_DEFAULT_RECV_PATH, clean);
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

static int _recv_exact(sdc_conn_handler_s *hnd, uint8_t *buf, size_t len)
{
    size_t total = 0;

    while (total < len) {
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

int sdc_recv_buf(void)
{
    if (g_sdc_state == SDC_UNINITIALIZED) {
        PD_LOG_ERROR_MSG("[SDC] sdc_recv_buf: module not initialized\n");
        return -1;
    }

    if (g_conn_proto != 1) {
        PD_LOG_ERROR_MSG("[SDC] sdc_recv_buf: TCP protocol required\n");
        return -1;
    }

    if (g_conn_handler.sock == -1) {
        if (sdc_prepare_tcp_server_socket() != 0) {
            PD_LOG_ERROR_MSG("[SDC] sdc_recv_buf: failed to prepare server socket\n");
            return -1;
        }
    }

    return _sdc_recv_one_packet();
}
